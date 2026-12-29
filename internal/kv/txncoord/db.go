// Package txncoord runs transactions on behalf of the clients of a node.
//
// The node a client talks to coordinates its transactions, wherever the data is.
// The coordinator keeps track of what a transaction has read and written, keeps it
// alive, and commits it by changing a single record. If the coordinator disappears,
// whoever comes across the transaction's intents finds out from that record what to
// do about them.
package txncoord

import (
	"context"
	"crypto/rand"
	"errors"
	mathrand "math/rand/v2"
	"sync"
	"time"

	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// attemptTimeout is how long to wait for an answer before asking again, perhaps
	// another node. A leader that has lost its followers does not answer.
	attemptTimeout = 3 * time.Second
	maxBackoff     = 250 * time.Millisecond
	// cleanupTimeout bounds the removal of a finished transaction's intents and record.
	// Intents that remain are dealt with by whoever needs the key.
	cleanupTimeout = 10 * time.Second
)

// ErrClosed is returned once the DB has been closed.
var ErrClosed = errors.New("txncoord: database is closed")

// Sender delivers a batch to whoever can serve it; see router.Router.Batch. An error
// means that it is unknown whether the batch took effect.
type Sender interface {
	Batch(ctx context.Context, req *pb.BatchRequest) (*pb.BatchResponse, error)
}

// DB starts transactions.
type DB struct {
	sender Sender
	clock  *hlc.Clock

	ctx     context.Context
	cancel  context.CancelFunc
	mu      sync.Mutex // so that nothing is added to cleanup once ctx is canceled
	cleanup sync.WaitGroup
}

func NewDB(sender Sender, clock *hlc.Clock) *DB {
	db := &DB{sender: sender, clock: clock}
	db.ctx, db.cancel = context.WithCancel(context.Background())
	return db
}

// Close abandons all transactions, as a crash would, and waits for background work
// to stop. Transactions that are still in use fail with ErrClosed.
func (db *DB) Close() {
	db.mu.Lock()
	db.cancel()
	db.mu.Unlock()
	db.cleanup.Wait()
}

// Run executes fn in a transaction and commits it. When the transaction conflicts
// with others in a way that waiting cannot resolve, it is undone and fn is called
// again, until that succeeds or ctx ends. fn must therefore have no side effects
// other than through the transaction.
//
// If the error is ErrAmbiguousCommit, the transaction may have been committed. After
// any other error it has not been.
func (db *DB) Run(ctx context.Context, isolation pb.Isolation, fn func(context.Context, *Txn) error) error {
	priority := randomPriority()
	for {
		t := db.begin(isolation, priority)
		err := fn(ctx, t)
		if err == nil {
			err = t.Commit(ctx)
		}
		if err == nil {
			return nil
		}
		// Ask the transaction, too: fn may have wrapped the error beyond recognition.
		retry := isRetry(err) || isRetry(t.err)
		t.Rollback()
		if !retry || ctx.Err() != nil {
			return err
		}
		// Grow more important with every defeat, to not lose forever.
		priority = min(max(priority+1, randomPriority()), maxPriority)
	}
}

// Begin starts a transaction that the caller has to commit or roll back. It takes
// precedence over all transactions of Run, because these can be repeated without
// bothering anyone. Between two of its own kind, chance decides which one gives way
// if both cannot go on.
func (db *DB) Begin(isolation pb.Isolation) *Txn {
	return db.begin(isolation, maxPriority+1+randomPriority())
}

// maxPriority is the highest priority of a transaction of Run.
const maxPriority = 1<<30 - 1

func randomPriority() int32 { return mathrand.Int32N(maxPriority + 1) }

func (db *DB) begin(isolation pb.Isolation, priority int32) *Txn {
	id := make([]byte, 16)
	rand.Read(id) // never fails
	now := db.clock.Now()
	limit := now
	limit.WallTime += int64(db.clock.MaxOffset())
	return &Txn{
		db:      db,
		validAt: now,
		writes:  make(map[string]hlc.Timestamp),
		meta: &pb.TxnMeta{
			Id:             id,
			Isolation:      isolation,
			Priority:       priority,
			ReadTimestamp:  pb.FromHLC(now),
			WriteTimestamp: pb.FromHLC(now),
			MaxTimestamp:   pb.FromHLC(limit),
			Observed:       make(map[int32]*pb.Timestamp),
		},
	}
}

// send delivers a batch and returns the answer, repeating it for as long as there is
// none. Everything a coordinator sends can be repeated safely.
//
// If an attempt went unanswered, it may still be on its way, and take effect at any time
// until the clock says lost. That is zero if there was none.
func (db *DB) send(ctx context.Context, req *pb.BatchRequest) (resp *pb.BatchResponse, lost hlc.Timestamp, err error) {
	for backoff := 10 * time.Millisecond; ; backoff = min(2*backoff, maxBackoff) {
		deadline := db.clock.Now()
		deadline.WallTime += int64(attemptTimeout)
		resp, err = db.attempt(ctx, req, deadline)
		if err == nil {
			db.clock.Update(pb.ToHLC(resp.Now))
			return resp, lost, nil
		}
		lost = deadline
		lost.WallTime += int64(db.clock.MaxOffset()) // whoever gets it goes by another clock
		if permanent(err) {
			return nil, lost, err
		}
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return nil, lost, ctx.Err()
		case <-db.ctx.Done():
			return nil, lost, ErrClosed
		}
	}
}

func (db *DB) attempt(ctx context.Context, req *pb.BatchRequest, deadline hlc.Timestamp) (*pb.BatchResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	defer context.AfterFunc(db.ctx, cancel)()
	return db.sender.Batch(ctx, &pb.BatchRequest{
		Header:   &pb.Header{Txn: req.Header.Txn, Deadline: pb.FromHLC(deadline)},
		Requests: req.Requests,
	})
}

// until returns how long it takes for the clock to reach ts.
func (db *DB) until(ts hlc.Timestamp) time.Duration {
	return time.Duration(ts.WallTime - db.clock.Now().WallTime)
}

// permanent reports whether err is about the request rather than about reaching
// someone who can serve it.
func permanent(err error) bool {
	switch status.Code(err) {
	case codes.InvalidArgument, codes.ResourceExhausted, codes.Unimplemented:
		return true
	default:
		return false
	}
}

// inBackground runs fn unless the DB is closed, which also cancels fn's context.
func (db *DB) inBackground(fn func(ctx context.Context)) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.ctx.Err() != nil {
		return
	}
	db.cleanup.Go(func() {
		ctx, cancel := context.WithTimeout(db.ctx, cleanupTimeout)
		defer cancel()
		fn(ctx)
	})
}
