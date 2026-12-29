package txncoord_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/kv/kvserver"
	"github.com/duchm1606/ducklingdb/internal/kv/kvtest"
	"github.com/duchm1606/ducklingdb/internal/kv/placement"
	"github.com/duchm1606/ducklingdb/internal/kv/txncoord"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/storage/mvcc"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
	"google.golang.org/protobuf/proto"
)

const (
	serializable = pb.Isolation_SERIALIZABLE
	snapshot     = pb.Isolation_SNAPSHOT
)

func newClock(skew time.Duration) *hlc.Clock {
	return hlc.NewClock(kvtest.Skew(skew), kvtest.MaxOffset)
}

// newCluster returns a cluster of one node, with a new range at each of the splits.
func newCluster(t *testing.T, splits ...string) *kvtest.Cluster {
	c := kvtest.New(t, kvtest.Options{Placement: &placement.Config{}})
	for i, key := range splits {
		c.Split(key, int64(i+100))
	}
	return c
}

// newSpreadCluster returns a cluster of three nodes that do not agree on the time, and of
// ranges that are led by different ones of them.
func newSpreadCluster(t *testing.T, splits ...string) *kvtest.Cluster {
	c := kvtest.New(t, kvtest.Options{Nodes: 3, Placement: &placement.Config{}, Wall: func(node int32) hlc.WallClock {
		return kvtest.Skew(time.Duration(node-2) * 200 * time.Millisecond)
	}})
	for i, key := range splits {
		c.Split(key, int64(i+100))
		if i%2 == 0 {
			c.MoveLeader(int64(i+100), 0)
		}
	}
	return c
}

// onEachLayout runs a test on a single range, on several, and on several that are spread
// over nodes.
func onEachLayout(t *testing.T, splits []string, test func(t *testing.T, c *kvtest.Cluster)) {
	for name, start := range map[string]func() *kvtest.Cluster{
		"one range": func() *kvtest.Cluster { return newCluster(t) },
		"ranges":    func() *kvtest.Cluster { return newCluster(t, splits...) },
		"nodes":     func() *kvtest.Cluster { return newSpreadCluster(t, splits...) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			test(t, start())
		})
	}
}

func newDB(t *testing.T, sender txncoord.Sender) *txncoord.DB {
	t.Helper()
	db := txncoord.NewDB(sender, newClock(0))
	t.Cleanup(db.Close)
	return db
}

// waitForNoIntents waits until all intents are resolved, on every node.
func waitForNoIntents(t *testing.T, c *kvtest.Cluster) {
	t.Helper()
	kvtest.Eventually(t, "removal of all intents", func() error {
		for _, n := range c.Nodes() {
			if _, _, err := mvcc.MVCCScan(n.Engine, []byte("A"), nil, hlc.Timestamp{WallTime: 1 << 62}, mvcc.ReadOptions{}); err != nil {
				return fmt.Errorf("node %d: %w", n.ID, err)
			}
		}
		return nil
	})
}

// waitForNoTrace waits until there are no records of transactions, either. That is only to
// be expected if none of them got in the way of another: who pushes a transaction that has
// just ended can create its record anew.
func waitForNoTrace(t *testing.T, c *kvtest.Cluster) {
	t.Helper()
	waitForNoIntents(t, c)
	kvtest.Eventually(t, "removal of all records", func() error {
		for _, n := range c.Nodes() {
			it, err := n.Engine.NewIterator()
			if err != nil {
				return err
			}
			defer it.Close()
			records := (keys.Span{}).Engine()[0]
			if it.Seek(records.Start) && records.Contains(it.Key()) {
				return fmt.Errorf("node %d has %q", n.ID, it.Key())
			}
		}
		return nil
	})
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func mustGet(t *testing.T, txn *txncoord.Txn, key string) string {
	t.Helper()
	value, err := txn.Get(testContext(t), []byte(key))
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	return string(value)
}

func mustPut(t *testing.T, txn *txncoord.Txn, key, value string) {
	t.Helper()
	if err := txn.Put(testContext(t), []byte(key), []byte(value)); err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
}

func mustCommit(t *testing.T, txn *txncoord.Txn) {
	t.Helper()
	if err := txn.Commit(testContext(t)); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

// readAll returns everything visible to a new transaction, as "key=value" items.
func readAll(t *testing.T, db *txncoord.DB) string {
	t.Helper()
	rows, err := db.Begin(serializable).Scan(testContext(t), []byte("a"), nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, row := range rows {
		out = append(out, fmt.Sprintf("%s=%s", row.Key, row.Value.GetRawBytes()))
	}
	return strings.Join(out, " ")
}

func increment(ctx context.Context, txn *txncoord.Txn, key string) error {
	value, err := txn.Get(ctx, []byte(key))
	if err != nil {
		return err
	}
	n, _ := strconv.Atoi(string(value))
	return txn.Put(ctx, []byte(key), []byte(strconv.Itoa(n+1)))
}

func TestWritesAreVisibleToSelfAtOnceAndToOthersAfterCommit(t *testing.T) {
	t.Parallel()
	onEachLayout(t, []string{"b"}, func(t *testing.T, c *kvtest.Cluster) {
		db := c.Node(1).DB
		txn := db.Begin(serializable)
		mustPut(t, txn, "a", "1")
		mustPut(t, txn, "b", "2")
		mustPut(t, txn, "a", "3")
		if err := txn.Delete(testContext(t), []byte("b")); err != nil {
			t.Fatal(err)
		}
		if a, b := mustGet(t, txn, "a"), mustGet(t, txn, "b"); a != "3" || b != "" {
			t.Errorf("the transaction sees a=%q b=%q", a, b)
		}
		if got := readAll(t, db); got != "" {
			t.Errorf("others see %q before the commit", got)
		}
		mustCommit(t, txn)
		if got := readAll(t, db); got != "a=3" {
			t.Errorf("others see %q after the commit", got)
		}
		if err := txn.Put(testContext(t), []byte("a"), nil); !errors.Is(err, txncoord.ErrTxnDone) {
			t.Errorf("a write after the commit returned %v", err)
		}
		waitForNoTrace(t, c)
	})
}

func TestRollbackLeavesNothing(t *testing.T) {
	t.Parallel()
	onEachLayout(t, []string{"b"}, func(t *testing.T, c *kvtest.Cluster) {
		db := c.Node(1).DB
		first := db.Begin(serializable)
		mustPut(t, first, "a", "1")
		mustCommit(t, first)

		txn := db.Begin(serializable)
		mustPut(t, txn, "a", "2")
		mustPut(t, txn, "a", "3")
		mustPut(t, txn, "b", "2")
		txn.Rollback()
		if got := readAll(t, db); got != "a=1" {
			t.Errorf("after the rollback the data is %q, want a=1", got)
		}
		waitForNoTrace(t, c)
	})
}

func TestUncontendedReadModifyWriteCommitsAtFirstAttempt(t *testing.T) {
	t.Parallel()
	onEachLayout(t, []string{"SNAP"}, func(t *testing.T, c *kvtest.Cluster) {
		db := c.Node(1).DB
		for _, isolation := range []pb.Isolation{serializable, snapshot} {
			attempts := 0
			for range 5 {
				if err := db.Run(testContext(t), isolation, func(ctx context.Context, txn *txncoord.Txn) error {
					attempts++
					return increment(ctx, txn, isolation.String())
				}); err != nil {
					t.Fatal(err)
				}
			}
			if attempts != 5 {
				t.Errorf("%s: 5 transactions took %d attempts", isolation, attempts)
			}
		}
	})
}

func TestConcurrentIncrementsAreAllCounted(t *testing.T) {
	t.Parallel()
	onEachLayout(t, []string{"SNAP"}, func(t *testing.T, c *kvtest.Cluster) {
		db := c.Node(1).DB
		const workers, each = 10, 5
		for _, isolation := range []pb.Isolation{serializable, snapshot} {
			var wg sync.WaitGroup
			for range workers {
				wg.Go(func() {
					for range each {
						if err := db.Run(testContext(t), isolation, func(ctx context.Context, txn *txncoord.Txn) error {
							return increment(ctx, txn, isolation.String())
						}); err != nil {
							t.Error(err)
						}
					}
				})
			}
			wg.Wait()
			if got := mustGet(t, db.Begin(serializable), isolation.String()); got != strconv.Itoa(workers*each) {
				t.Errorf("%s: counted %s, want %d", isolation, got, workers*each)
			}
		}
	})
}

// Two transactions each check that both doctors are on call and take one off. Any
// serial order leaves one on call.
func TestWriteSkew(t *testing.T) {
	t.Parallel()
	onEachLayout(t, []string{"b"}, func(t *testing.T, c *kvtest.Cluster) {
		db := c.Node(1).DB
		for _, isolation := range []pb.Isolation{serializable, snapshot} {
			setup := db.Begin(serializable)
			mustPut(t, setup, "alice", "on")
			mustPut(t, setup, "bob", "on")
			mustCommit(t, setup)

			first, second := db.Begin(isolation), db.Begin(isolation)
			for _, txn := range []*txncoord.Txn{first, second} {
				mustGet(t, txn, "alice")
				mustGet(t, txn, "bob")
			}
			mustPut(t, first, "alice", "off")
			mustPut(t, second, "bob", "off")
			mustCommit(t, first)
			err := second.Commit(testContext(t))
			second.Rollback()
			if allowed := isolation == snapshot; allowed != (err == nil) || !allowed && !txncoord.IsRetry(err) {
				t.Errorf("%s: the second commit returned %v", isolation, err)
			}
		}
	})
}

func TestPhantomPreventsCommit(t *testing.T) {
	t.Parallel()
	onEachLayout(t, []string{"b", "f", "r"}, func(t *testing.T, c *kvtest.Cluster) {
		db := c.Node(1).DB
		txn := db.Begin(serializable)
		if rows, err := txn.Scan(testContext(t), []byte("a"), []byte("m"), 0); err != nil || len(rows) != 0 {
			t.Fatalf("scan: %v, %v", rows, err)
		}
		other := db.Begin(serializable)
		mustPut(t, other, "c", "1")
		mustGet(t, other, "result")
		mustCommit(t, other)

		mustPut(t, txn, "result", "[a, m) is empty")
		err := txn.Commit(testContext(t))
		txn.Rollback()
		if !txncoord.IsRetry(err) {
			t.Errorf("commit returned %v, although a key has appeared in the range it scanned and it must come after the other's read of result", err)
		}
	})
}

func TestSnapshotTransactionDoesNotOverwriteUnseenChange(t *testing.T) {
	t.Parallel()
	onEachLayout(t, []string{"c"}, func(t *testing.T, c *kvtest.Cluster) {
		db := c.Node(1).DB
		txn := db.Begin(snapshot)
		mustGet(t, txn, "k")
		other := db.Begin(snapshot)
		mustPut(t, other, "k", "theirs")
		mustCommit(t, other)
		if err := txn.Put(testContext(t), []byte("k"), []byte("mine")); !txncoord.IsRetry(err) {
			t.Errorf("put returned %v, want a retry error", err)
		}
		txn.Rollback()
		if got := readAll(t, db); got != "k=theirs" {
			t.Errorf("data is %q", got)
		}
	})
}

// Run must notice a conflict even if fn reports it as some error of its own.
func TestRunRetriesWhenTheConflictIsDisguised(t *testing.T) {
	db := newCluster(t).Node(1).DB
	attempts := 0
	err := db.Run(testContext(t), snapshot, func(ctx context.Context, txn *txncoord.Txn) error {
		attempts++
		mustGet(t, txn, "k")
		if attempts == 1 {
			other := db.Begin(snapshot)
			mustPut(t, other, "k", "theirs")
			mustCommit(t, other)
		}
		if err := txn.Put(ctx, []byte("k"), []byte("mine")); err != nil {
			return errors.New("something went wrong")
		}
		return nil
	})
	if err != nil || attempts != 2 {
		t.Errorf("err = %v after %d attempts, want success at the second", err, attempts)
	}
}

func TestErrorFromCallerRollsBackWithoutRetry(t *testing.T) {
	db := newCluster(t).Node(1).DB
	refused := errors.New("insufficient funds")
	attempts := 0
	err := db.Run(testContext(t), serializable, func(ctx context.Context, txn *txncoord.Txn) error {
		attempts++
		mustPut(t, txn, "k", "v")
		return refused
	})
	if err != refused || attempts != 1 {
		t.Errorf("got %v after %d attempts", err, attempts)
	}
	if got := readAll(t, db); got != "" {
		t.Errorf("data is %q", got)
	}
}

// A client writes through one node and then reads through another, whose clock is
// behind. It must see its own write.
func TestReadSeesAcknowledgedWriteDespiteClockSkew(t *testing.T) {
	r := newCluster(t).Node(1).Router
	fast := txncoord.NewDB(r, newClock(200*time.Millisecond))
	t.Cleanup(fast.Close)
	for i := range 5 {
		// A new gateway each time, or it would learn the time from the first answer.
		slow := txncoord.NewDB(r, newClock(-200*time.Millisecond))
		t.Cleanup(slow.Close)

		want := strconv.Itoa(i)
		write := fast.Begin(serializable)
		mustPut(t, write, "k", want)
		mustCommit(t, write)
		if got := mustGet(t, slow.Begin(serializable), "k"); got != want {
			t.Errorf("read %q after %q had been committed", got, want)
		}
	}
}

// A transaction that runs for longer than it would survive without heartbeats.
func TestHeartbeatKeepsLongTransactionAlive(t *testing.T) {
	t.Parallel()
	db := newCluster(t).Node(1).DB
	txn := db.Begin(serializable)
	txn.SetPriority(1 << 30)
	mustPut(t, txn, "k", "slow")

	impatient := db.Begin(serializable)
	impatient.SetPriority(0)
	done := make(chan error, 1)
	go func() { done <- impatient.Put(testContext(t), []byte("k"), []byte("impatient")) }()
	select {
	case err := <-done:
		t.Fatalf("a live transaction's intent was overwritten (%v)", err)
	case <-time.After(kvserver.TxnExpiry + 2*time.Second):
	}
	mustCommit(t, txn)
	if err := <-done; err != nil {
		t.Errorf("the waiting write failed after the commit: %v", err)
	}
	impatient.Rollback()
}

// interceptor lets a test decide what happens to each batch.
type interceptor struct {
	txncoord.Sender
	deliver func(ctx context.Context, next txncoord.Sender, req *pb.BatchRequest) (*pb.BatchResponse, error)
}

func (i interceptor) Batch(ctx context.Context, req *pb.BatchRequest) (*pb.BatchResponse, error) {
	return i.deliver(ctx, i.Sender, req)
}

// moveAhead makes a transaction commit later than it has written so far. For that, somebody
// reads b before it writes there.
func moveAhead(t *testing.T, db *txncoord.DB, txn *txncoord.Txn) {
	t.Helper()
	mustGet(t, db.Begin(serializable), "b")
	mustPut(t, txn, "b", "v")
}

// Whoever finds an intent looks up whether it is committed. But if it still has a lower
// timestamp than the commit, its node may not know that so much time has passed, and take
// the commit for something that is yet to happen. So nobody must be told of the commit
// before the intent has moved. If none has to, there is no reason to wait.
func TestCommitWaitsForIntentsThatMove(t *testing.T) {
	n := newCluster(t, "m").Node(1)
	readAll(t, n.DB) // so that the new range has a leader, which moves what began before it
	for _, moves := range []bool{false, true} {
		release := make(chan struct{})
		db := newDB(t, interceptor{n.Router, func(ctx context.Context, next txncoord.Sender, req *pb.BatchRequest) (*pb.BatchResponse, error) {
			if req.Requests[0].GetResolveIntent() != nil {
				<-release
			}
			return next.Batch(ctx, req)
		}})
		txn := db.Begin(serializable)
		mustPut(t, txn, "a", "v")
		mustPut(t, txn, "x", "v")
		if moves {
			moveAhead(t, n.DB, txn)
		}
		committed := make(chan error, 1)
		go func() { committed <- txn.Commit(testContext(t)) }()
		waits := false
		select {
		case err := <-committed:
			committed <- err
		case <-time.After(200 * time.Millisecond):
			waits = true
		}
		close(release)
		if err := <-committed; err != nil {
			t.Error(err)
		}
		if waits != moves {
			t.Errorf("an intent has to be moved: %v, but the commit waits for it: %v", moves, waits)
		}
	}
}

// The answer to a commit gets lost. When it is repeated, what the transaction has read has
// changed in the meantime: by its own write, which somebody who came across it has seen
// to be committed.
func TestCommitThatSucceededIsNotReportedAsFailed(t *testing.T) {
	n := newCluster(t, "m").Node(1)
	lost := false
	db := newDB(t, interceptor{n.Router, func(ctx context.Context, next txncoord.Sender, req *pb.BatchRequest) (*pb.BatchResponse, error) {
		if lost || !req.Requests[len(req.Requests)-1].GetEndTxn().GetCommit() {
			return next.Batch(ctx, req)
		}
		lost = true
		if resp, err := next.Batch(ctx, req); err != nil || resp.Error != nil {
			t.Errorf("precondition: the commit returned %v, %v", err, resp.GetError())
		}
		if got := mustGet(t, n.DB.Begin(serializable), "x"); got != "v" {
			t.Errorf("precondition: x is %q after the commit", got)
		}
		return nil, errors.New("answer lost")
	}})
	txn := db.Begin(serializable)
	mustPut(t, txn, "a", "v")
	mustGet(t, txn, "x")
	mustPut(t, txn, "x", "v")
	moveAhead(t, n.DB, txn) // so that it has to check again what it has read
	mustCommit(t, txn)
	if got := readAll(t, n.DB); got != "a=v b=v x=v" {
		t.Errorf("the data is %q", got)
	}
}

// The answers to a write and to the commit are lost, so both are repeated. After the
// transaction has ended the network delivers the first copies once more. They must
// not bring back a value the transaction itself had overwritten.
func TestStragglersCannotReviveFinishedTransaction(t *testing.T) {
	r := newCluster(t).Node(1).Router
	var copies []*pb.BatchRequest
	db := newDB(t, interceptor{r, func(ctx context.Context, next txncoord.Sender, req *pb.BatchRequest) (*pb.BatchResponse, error) {
		first := req.Requests[len(req.Requests)-1]
		if first.GetPut() != nil && len(copies) == 0 || first.GetEndTxn() != nil && len(copies) == 1 {
			copies = append(copies, proto.CloneOf(req))
			next.Batch(ctx, req)
			return nil, errors.New("answer lost")
		}
		return next.Batch(ctx, req)
	}})
	txn := db.Begin(serializable)
	mustPut(t, txn, "k", "first")
	mustPut(t, txn, "k", "second")
	mustCommit(t, txn)
	if len(copies) != 2 {
		t.Fatalf("precondition: %d answers were lost, want 2", len(copies))
	}
	for _, when := range []string{"at once", "after the cleanup"} {
		for _, req := range copies {
			r.Batch(testContext(t), req) // may well be refused
		}
		if got := readAll(t, newDB(t, r)); got != "k=second" {
			t.Errorf("%s: the data is %q, want k=second", when, got)
		}
		db.WaitForCleanup()
	}
}

// The same, for a transaction that fails to commit. The first copies of its write and of
// its commit were late, not lost, and arrive when nobody remembers it.
func TestStragglersCannotCommitFailedTransaction(t *testing.T) {
	t.Parallel()
	n := newCluster(t).Node(1)
	var copies []*pb.BatchRequest
	db := newDB(t, interceptor{n.Router, func(ctx context.Context, next txncoord.Sender, req *pb.BatchRequest) (*pb.BatchResponse, error) {
		last := req.Requests[len(req.Requests)-1]
		switch {
		case last.GetPut() != nil && len(copies) == 0:
			copies = append(copies, proto.CloneOf(req))
			return nil, errors.New("not delivered in time")
		case last.GetEndTxn().GetCommit() && len(copies) == 1:
			copies = append(copies, proto.CloneOf(req))
			// Something it has read changes, and a reader makes it commit after that.
			other := n.DB.Begin(serializable)
			mustPut(t, other, "seen", "new")
			mustCommit(t, other)
			mustGet(t, n.DB.Begin(serializable), "k")
			return nil, errors.New("not delivered in time")
		}
		return next.Batch(ctx, req)
	}})
	txn := db.Begin(serializable)
	mustGet(t, txn, "seen")
	mustPut(t, txn, "k", "v")
	if err := txn.Commit(testContext(t)); !txncoord.IsRetry(err) || len(copies) != 2 {
		t.Fatalf("precondition: the commit returned %v, and %d requests were late", err, len(copies))
	}
	txn.Rollback()
	db.WaitForCleanup()
	for _, req := range copies {
		n.Router.Batch(testContext(t), req) // may well be refused
	}
	if got := readAll(t, n.DB); got != "seen=new" {
		t.Errorf("the data is %q, although the transaction has failed", got)
	}
}

// The network loses answers and delivers requests again later, out of order. Every
// transaction must still take effect exactly once, and leave no intents behind.
func TestLostAnswersAndStragglers(t *testing.T) {
	t.Parallel()
	onEachLayout(t, []string{"k1", "k2", "l"}, func(t *testing.T, c *kvtest.Cluster) {
		var lost atomic.Int64
		var stragglers sync.WaitGroup
		unreliable := func(ctx context.Context, next txncoord.Sender, req *pb.BatchRequest) (*pb.BatchResponse, error) {
			if rand.IntN(4) > 0 {
				return next.Batch(ctx, req)
			}
			again := proto.CloneOf(req)
			stragglers.Go(func() {
				time.Sleep(time.Duration(rand.IntN(150)) * time.Millisecond)
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				next.Batch(ctx, again)
			})
			lost.Add(1)
			if rand.IntN(2) == 0 {
				return nil, errors.New("request not delivered in time")
			}
			next.Batch(ctx, req)
			return nil, errors.New("answer lost")
		}
		var dbs []*txncoord.DB
		for _, n := range c.Nodes() {
			dbs = append(dbs, newDB(t, interceptor{n.Router, unreliable}))
		}

		const workers, each, numKeys = 6, 5, 3
		var wg sync.WaitGroup
		for w := range workers {
			wg.Go(func() {
				for i := range each {
					if err := dbs[w%len(dbs)].Run(testContext(t), serializable, func(ctx context.Context, txn *txncoord.Txn) error {
						for _, k := range []int{i % numKeys, (i + 1) % numKeys} {
							// Write twice, so that a straggler could undo the second.
							key := fmt.Sprintf("k%d", k)
							if err := txn.Put(ctx, []byte("last"), []byte(key)); err != nil {
								return err
							}
							if err := increment(ctx, txn, key); err != nil {
								return err
							}
							if err := increment(ctx, txn, key); err != nil {
								return err
							}
						}
						return nil
					}); err != nil {
						t.Error(err)
					}
				}
			})
		}
		wg.Wait()
		for _, db := range dbs {
			db.WaitForCleanup() // which can leave stragglers, too
		}
		stragglers.Wait()
		sum := 0
		reader := c.Node(1).DB.Begin(serializable)
		for k := range numKeys {
			n, _ := strconv.Atoi(mustGet(t, reader, fmt.Sprintf("k%d", k)))
			sum += n
		}
		if want := workers * each * 4; sum != want {
			t.Errorf("counted %d increments, want %d (%d answers were lost)", sum, want, lost.Load())
		}
		if lost.Load() == 0 {
			t.Error("no answers were lost; the test shows nothing")
		}
		waitForNoIntents(t, c)
	})
}

// Each transaction reads some lists and appends its number to some of them. The
// final lists give the order of all writes, and what each transaction read gives its
// place among them. The history is serializable if and only if the dependencies
// that follow have no cycle.
//
// Moreover, whoever begins after another transaction was acknowledged has to see what
// that one wrote, whatever the clocks of the nodes involved say.
func TestHistoryIsSerializable(t *testing.T) {
	t.Parallel()
	onEachLayout(t, []string{"list1", "list3", "list4", "list6", "list8"}, func(t *testing.T, c *kvtest.Cluster) {
		checkHistory(t, c, 200, func() {})
	})
	t.Run("splits meanwhile", func(t *testing.T) {
		t.Parallel()
		c := newSpreadCluster(t, "list3")
		checkHistory(t, c, 400, func() {
			for i, key := range []string{"list6", "list8", "list1", "list2", "list10", "list4"} {
				c.Split(key, int64(i+200))
				c.MoveLeader(int64(i+200), 0)
			}
		})
	})
	t.Run("moves meanwhile", func(t *testing.T) {
		t.Parallel()
		c := newSpreadCluster(t, "list3")
		c.AddNode()
		checkHistory(t, c, 400, func() {
			// In the end neither of the two ranges has a replica where it was at first.
			for _, m := range []struct {
				rangeID  int64
				from, to int32
			}{{100, 1, 4}, {1, 2, 4}, {100, 2, 1}, {1, 1, 2}, {100, 3, 2}, {1, 3, 1}} {
				c.MoveReplica(m.rangeID, m.from, m.to)
			}
		})
	})
}

func checkHistory(t *testing.T, c *kvtest.Cluster, numTxns int, meanwhile func()) {
	const concurrency, numKeys = 25, 12
	type txnLog struct {
		reads           map[int]string // key -> list as read
		writes          []int
		began, finished time.Time
	}
	// Who loses starts over, with no limit to how often. On a slow machine that can take a
	// while with so many clients for so few keys.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	logs := make([]txnLog, numTxns)
	var next atomic.Int64
	var wg sync.WaitGroup
	for w := range concurrency {
		db := c.Nodes()[w%len(c.Nodes())].DB
		wg.Go(func() {
			for i := int(next.Add(1)) - 1; i < numTxns; i = int(next.Add(1)) - 1 {
				chosen := rand.Perm(numKeys)
				start := time.Now()
				before, attempts := start, 0
				err := db.Run(ctx, serializable, func(ctx context.Context, txn *txncoord.Txn) error {
					attempts++
					// Reads three lists, and appends to one or two of them.
					entry := txnLog{reads: map[int]string{}, writes: chosen[:1+i%2], began: before}
					before = time.Now() // the next attempt will begin later
					for _, k := range chosen[:3] {
						value, err := txn.Get(ctx, []byte(fmt.Sprint("list", k)))
						if err != nil {
							return err
						}
						entry.reads[k] = string(value)
					}
					for _, k := range entry.writes {
						list := strings.Fields(entry.reads[k])
						list = append(list, strconv.Itoa(i))
						if err := txn.Put(ctx, []byte(fmt.Sprint("list", k)), []byte(strings.Join(list, " "))); err != nil {
							return err
						}
					}
					logs[i] = entry
					return nil
				})
				if err != nil {
					t.Errorf("transaction %d failed in attempt %d, which began after %v: %v", i, attempts, before.Sub(start), err)
				}
				logs[i].finished = time.Now()
			}
		})
	}
	meanwhile()
	wg.Wait()
	if t.Failed() {
		return // what follows is only true of transactions that have committed
	}

	after := make([]map[int]bool, numTxns) // after[a][b]: b must come after a
	for i := range after {
		after[i] = map[int]bool{}
	}
	order := func(a, b string) {
		x, _ := strconv.Atoi(a)
		y, _ := strconv.Atoi(b)
		if x != y {
			after[x][y] = true
		}
	}
	final := c.Node(1).DB.Begin(serializable)
	for k := range numKeys {
		list := strings.Fields(mustGet(t, final, fmt.Sprint("list", k)))
		for i := 1; i < len(list); i++ {
			order(list[i-1], list[i])
		}
		for i, entry := range logs {
			self := strconv.Itoa(i)
			if slices.Contains(entry.writes, k) && !slices.Contains(list, self) {
				t.Fatalf("transaction %d committed, but its write to list %d is lost", i, k)
			}
			read, ok := entry.reads[k]
			if !ok {
				continue
			}
			seen := strings.Fields(read)
			if len(seen) > len(list) || !slices.Equal(seen, list[:len(seen)]) {
				t.Fatalf("transaction %d read %v from list %d, which never had that value; it ended as %v", i, seen, k, list)
			}
			if len(seen) > 0 {
				order(seen[len(seen)-1], self)
			}
			if len(seen) < len(list) {
				order(self, list[len(seen)])
			}
			for _, missed := range list[len(seen):] {
				if m, _ := strconv.Atoi(missed); logs[m].finished.Before(entry.began) {
					t.Errorf("transaction %d did not see the write of %d to list %d, acknowledged %v before it began",
						i, m, k, entry.began.Sub(logs[m].finished))
				}
			}
		}
	}
	const unvisited, active, finished = 0, 1, 2
	state := make([]int, numTxns)
	var visit func(i int, path []int)
	visit = func(i int, path []int) {
		path = append(path, i)
		if state[i] == active {
			t.Fatalf("not serializable: each of these has to come before the next: %v", path)
		}
		if state[i] == finished {
			return
		}
		state[i] = active
		for j := range after[i] {
			visit(j, path)
		}
		state[i] = finished
	}
	for i := range numTxns {
		visit(i, nil)
	}
	waitForNoIntents(t, c)
}
