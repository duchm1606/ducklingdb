// Package exec plans and runs SQL statements inside a transaction.
//
// A query becomes a tree of nodes that pull rows from each other; the leaves read from
// the transaction. The same trees find the rows for UPDATE and DELETE. Nothing here
// commits or retries: that is up to the owner of the transaction.
package exec

import (
	"context"

	"github.com/auxten/postgresql-parser/pkg/sql/sem/tree"

	"github.com/duchm1606/ducklingdb/internal/kv/txncoord"
	"github.com/duchm1606/ducklingdb/internal/sql/catalog"
	"github.com/duchm1606/ducklingdb/internal/sql/sem"
	"github.com/duchm1606/ducklingdb/internal/sql/sqlerr"
)

// Column describes a column of a result.
type Column struct {
	Name string
	Type sem.Type
}

// Result is what a statement returns.
type Result struct {
	Tag     string   // what has been done, as in "INSERT 0 3"
	Columns []Column // nil if the statement does not return rows
	Rows    []sem.Row
}

// Execute runs stmt in txn. After an error, the transaction must be rolled back.
func Execute(ctx context.Context, txn *txncoord.Txn, stmt tree.Statement) (*Result, error) {
	p := &planner{ctx: ctx, txn: txn}
	switch s := stmt.(type) {
	case *tree.Select:
		return p.runQuery(s)
	case *tree.Insert:
		return p.insert(s)
	case *tree.Update:
		return p.update(s)
	case *tree.Delete:
		return p.delete(s)
	case *tree.CreateTable:
		return p.createTable(s)
	case *tree.DropTable:
		return p.dropTable(s)
	case *tree.ShowTables:
		return p.showTables(s)
	default:
		return nil, sqlerr.Unsupported("%s", stmt.StatementTag())
	}
}

func (p *planner) runQuery(s *tree.Select) (*Result, error) {
	rel, err := p.query(s)
	if err != nil {
		return nil, err
	}
	res := &Result{Columns: make([]Column, len(rel.scope))}
	for i, c := range rel.scope {
		res.Columns[i] = Column{Name: c.Name, Type: c.Type}
	}
	if res.Rows, err = drain(p.ctx, rel.node); err != nil {
		return nil, err
	}
	res.Tag = "SELECT " + sem.Format(int64(len(res.Rows)))
	return res, nil
}

func (p *planner) showTables(s *tree.ShowTables) (*Result, error) {
	if s.ExplicitCatalog || s.ExplicitSchema || s.WithComment {
		return nil, sqlerr.Unsupported("%s", tree.AsString(s))
	}
	tables, err := catalog.List(p.ctx, p.txn)
	if err != nil {
		return nil, err
	}
	res := &Result{Tag: "SHOW TABLES " + sem.Format(int64(len(tables))), Columns: []Column{{"table_name", sem.Text}}}
	for _, t := range tables {
		res.Rows = append(res.Rows, sem.Row{t.Name})
	}
	return res, nil
}
