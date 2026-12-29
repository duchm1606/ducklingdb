// Package sql runs SQL statements for clients, in the transactions they ask for.
package sql

import (
	"context"
	"errors"

	"github.com/auxten/postgresql-parser/pkg/sql/parser"
	"github.com/auxten/postgresql-parser/pkg/sql/sem/tree"

	"github.com/duchm1606/ducklingdb/internal/kv/txncoord"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/sql/exec"
	"github.com/duchm1606/ducklingdb/internal/sql/sqlerr"
)

// State says where a session is with respect to transactions.
type State byte

const (
	Idle          State = 'I' // no transaction has been opened with BEGIN
	InTransaction State = 'T'
	Failed        State = 'E' // the open transaction was undone; the client has to end it
)

// Session executes the statements of one client, one at a time.
type Session struct {
	db    *txncoord.DB
	state State
	txn   *txncoord.Txn // set in state InTransaction
}

func NewSession(db *txncoord.DB) *Session {
	return &Session{db: db, state: Idle}
}

func (s *Session) State() State { return s.state }

// Close undoes the transaction in progress, if any.
func (s *Session) Close() { s.setState(Idle) }

// setState ends the current transaction, unless it has ended already.
func (s *Session) setState(state State) {
	if s.txn != nil {
		s.txn.Rollback()
		s.txn = nil
	}
	s.state = state
}

// Execute runs all statements in query and returns their results.
//
// Outside of BEGIN and COMMIT, successive statements form a single transaction, which
// is repeated by itself after a conflict with others. A transaction that a client has
// opened itself is not: the client may have acted on what it read. It gets an error
// with the code sqlerr.SerializationFailure and has to start over.
//
// After an error, Execute returns the results of the statements before it that have
// not been undone. All errors have a SQLSTATE.
func (s *Session) Execute(ctx context.Context, query string) ([]*exec.Result, error) {
	if nesting(query) > maxNesting {
		return nil, s.fail(sqlerr.New(sqlerr.StatementTooComplex, "the statement is nested too deeply"))
	}
	stmts, err := parser.Parse(query)
	if err != nil {
		return nil, s.fail(sqlerr.New(sqlerr.Syntax, "%v", err))
	}
	var results []*exec.Result
	for len(stmts) > 0 {
		n := 0
		for s.state == Idle && n < len(stmts) && !isControl(stmts[n].AST) {
			n++
		}
		var done []*exec.Result
		if n > 0 {
			done, err = s.runImplicit(ctx, stmts[:n])
		} else {
			n, done = 1, make([]*exec.Result, 1)
			done[0], err = s.runOne(ctx, stmts[0].AST)
		}
		if err != nil {
			return results, s.fail(err)
		}
		results, stmts = append(results, done...), stmts[n:]
	}
	return results, nil
}

// maxNesting limits the depth of syntax trees, and thereby the stack it takes to walk
// one. A goroutine that needs more stack than there is takes the whole process down.
const maxNesting = 100_000

// nesting returns an upper bound for the depth of the syntax tree of query. It takes at
// least one token to go one level deeper, and things separated by a comma are next to
// each other. So long lists do not count.
func nesting(query string) int {
	tokens, _ := parser.Tokens(query) // the parser will report any error
	deepest, depth := 0, 0
	outside := []int{0} // the depth at which each of the open lists started
	for _, token := range tokens {
		depth++
		switch token.TokenID {
		case '(':
			outside = append(outside, depth)
		case ')':
			if len(outside) > 1 {
				depth, outside = outside[len(outside)-1], outside[:len(outside)-1]
			}
		case ',', ';':
			depth = outside[len(outside)-1]
		}
		deepest = max(deepest, depth)
	}
	return deepest
}

// fail undoes the open transaction after an error, and gives the error a SQLSTATE.
func (s *Session) fail(err error) error {
	if s.state == InTransaction {
		s.setState(Failed)
	}
	var retry *txncoord.RetryError
	switch {
	case sqlerr.CodeOf(err) != "":
		return err
	case errors.As(err, &retry):
		return sqlerr.New(sqlerr.SerializationFailure, "could not serialize access, try the transaction again: %s", retry.Reason)
	case errors.Is(err, txncoord.ErrAmbiguousCommit):
		return sqlerr.New(sqlerr.CompletionUnknown, "it is unknown whether the transaction was committed")
	case errors.Is(err, txncoord.ErrClosed):
		return sqlerr.New(sqlerr.ShuttingDown, "the server is shutting down")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return sqlerr.New(sqlerr.QueryCanceled, "canceling statement due to user request")
	default:
		return sqlerr.New(sqlerr.Internal, "%v", err)
	}
}

func isControl(stmt tree.Statement) bool {
	switch stmt.(type) {
	case *tree.BeginTransaction, *tree.CommitTransaction, *tree.RollbackTransaction:
		return true
	}
	return false
}

func (s *Session) runImplicit(ctx context.Context, stmts parser.Statements) ([]*exec.Result, error) {
	var results []*exec.Result
	err := s.db.Run(ctx, pb.Isolation_SERIALIZABLE, func(ctx context.Context, txn *txncoord.Txn) error {
		results = nil
		for _, stmt := range stmts {
			res, err := exec.Execute(ctx, txn, stmt.AST)
			if err != nil {
				return err
			}
			results = append(results, res)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return results, nil
}

// runOne executes a statement in the open transaction, or one that begins or ends it.
func (s *Session) runOne(ctx context.Context, stmt tree.Statement) (*exec.Result, error) {
	switch stmt := stmt.(type) {
	case *tree.RollbackTransaction:
		if s.state == Idle {
			return nil, errNoTransaction
		}
		s.setState(Idle)
		return &exec.Result{Tag: "ROLLBACK"}, nil

	case *tree.CommitTransaction:
		switch s.state {
		case Idle:
			return nil, errNoTransaction
		case Failed:
			s.setState(Idle)
			return &exec.Result{Tag: "ROLLBACK"}, nil
		}
		err := s.txn.Commit(ctx)
		s.setState(Idle)
		return &exec.Result{Tag: "COMMIT"}, err

	case *tree.BeginTransaction:
		if s.state == Idle {
			// All isolation levels may be served with a stricter one.
			if m := stmt.Modes; m.ReadWriteMode == tree.ReadOnly || m.AsOf.Expr != nil || m.UserPriority != tree.UnspecifiedUserPriority {
				return nil, sqlerr.Unsupported("%s", tree.AsString(stmt))
			}
			s.state, s.txn = InTransaction, s.db.Begin(pb.Isolation_SERIALIZABLE)
			return &exec.Result{Tag: "BEGIN"}, nil
		}
		if s.state == InTransaction {
			return nil, sqlerr.New(sqlerr.ActiveTransaction, "there is already a transaction in progress")
		}
	}
	if s.state == Failed {
		return nil, sqlerr.New(sqlerr.FailedTransaction, "current transaction is aborted, commands ignored until end of transaction block")
	}
	return exec.Execute(ctx, s.txn, stmt)
}

var errNoTransaction = sqlerr.New(sqlerr.NoActiveTransaction, "there is no transaction in progress")
