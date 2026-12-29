package txncoord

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

	"github.com/duchm1606/ducklingdb/internal/kv/kvserver"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/raft"
	"github.com/duchm1606/ducklingdb/internal/storage/lsm"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
	"google.golang.org/protobuf/proto"
)

const (
	serializable = pb.Isolation_SERIALIZABLE
	snapshot     = pb.Isolation_SNAPSHOT
)

// server is a Sender that delivers straight to a group of one replica.
type server struct{ *kvserver.Replica }

func (s server) Batch(ctx context.Context, req *pb.BatchRequest) (*pb.BatchResponse, error) {
	return s.Send(ctx, req)
}

func newServer(t *testing.T) server {
	t.Helper()
	eng, err := lsm.OpenLSM(lsm.LSMOptions{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { eng.Close() })
	logStorage := raft.NewLSMLogStorage(eng)
	r := kvserver.NewReplica(1, raft.NewRawNode(1, []uint64{1}, logStorage), logStorage, eng, newClock(0), func([]raft.Message) {})
	r.Start()
	t.Cleanup(r.Stop)
	for deadline := time.Now().Add(5 * time.Second); r.Lead() != 1; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no leader")
		}
	}
	return server{r}
}

type skewedClock time.Duration

func (c skewedClock) Now() int64 { return time.Now().Add(time.Duration(c)).UnixNano() }

func newClock(skew time.Duration) *hlc.Clock {
	return hlc.NewClock(skewedClock(skew), 500*time.Millisecond)
}

func newDB(t *testing.T, sender Sender) *DB {
	t.Helper()
	db := NewDB(sender, newClock(0))
	t.Cleanup(db.Close)
	return db
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func mustGet(t *testing.T, txn *Txn, key string) string {
	t.Helper()
	value, err := txn.Get(testContext(t), []byte(key))
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	return string(value)
}

func mustPut(t *testing.T, txn *Txn, key, value string) {
	t.Helper()
	if err := txn.Put(testContext(t), []byte(key), []byte(value)); err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
}

func mustCommit(t *testing.T, txn *Txn) {
	t.Helper()
	if err := txn.Commit(testContext(t)); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

// readAll returns everything visible to a new transaction, as "key=value" items.
func readAll(t *testing.T, db *DB) string {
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

func increment(ctx context.Context, txn *Txn, key string) error {
	value, err := txn.Get(ctx, []byte(key))
	if err != nil {
		return err
	}
	n, _ := strconv.Atoi(string(value))
	return txn.Put(ctx, []byte(key), []byte(strconv.Itoa(n+1)))
}

func TestWritesAreVisibleToSelfAtOnceAndToOthersAfterCommit(t *testing.T) {
	db := newDB(t, newServer(t))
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
	if err := txn.Put(testContext(t), []byte("a"), nil); !errors.Is(err, ErrTxnDone) {
		t.Errorf("a write after the commit returned %v", err)
	}
}

func TestRollbackLeavesNothing(t *testing.T) {
	db := newDB(t, newServer(t))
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
}

func TestUncontendedReadModifyWriteCommitsAtFirstAttempt(t *testing.T) {
	db := newDB(t, newServer(t))
	for _, isolation := range []pb.Isolation{serializable, snapshot} {
		attempts := 0
		for range 5 {
			if err := db.Run(testContext(t), isolation, func(ctx context.Context, txn *Txn) error {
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
}

func TestConcurrentIncrementsAreAllCounted(t *testing.T) {
	t.Parallel()
	db := newDB(t, newServer(t))
	const workers, each = 10, 5
	for _, isolation := range []pb.Isolation{serializable, snapshot} {
		var wg sync.WaitGroup
		for range workers {
			wg.Go(func() {
				for range each {
					if err := db.Run(testContext(t), isolation, func(ctx context.Context, txn *Txn) error {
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
}

// Two transactions each check that both doctors are on call and take one off. Any
// serial order leaves one on call.
func TestWriteSkew(t *testing.T) {
	db := newDB(t, newServer(t))
	for _, isolation := range []pb.Isolation{serializable, snapshot} {
		setup := db.Begin(serializable)
		mustPut(t, setup, "alice", "on")
		mustPut(t, setup, "bob", "on")
		mustCommit(t, setup)

		first, second := db.Begin(isolation), db.Begin(isolation)
		for _, txn := range []*Txn{first, second} {
			mustGet(t, txn, "alice")
			mustGet(t, txn, "bob")
		}
		mustPut(t, first, "alice", "off")
		mustPut(t, second, "bob", "off")
		mustCommit(t, first)
		err := second.Commit(testContext(t))
		second.Rollback()
		if allowed := isolation == snapshot; allowed != (err == nil) || !allowed && !isRetry(err) {
			t.Errorf("%s: the second commit returned %v", isolation, err)
		}
	}
}

func TestPhantomPreventsCommit(t *testing.T) {
	db := newDB(t, newServer(t))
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
	if !isRetry(err) {
		t.Errorf("commit returned %v, although a key has appeared in the range it scanned and it must come after the other's read of result", err)
	}
}

func TestSnapshotTransactionDoesNotOverwriteUnseenChange(t *testing.T) {
	db := newDB(t, newServer(t))
	txn := db.Begin(snapshot)
	mustGet(t, txn, "k")
	other := db.Begin(snapshot)
	mustPut(t, other, "k", "theirs")
	mustCommit(t, other)
	if err := txn.Put(testContext(t), []byte("k"), []byte("mine")); !isRetry(err) {
		t.Errorf("put returned %v, want a retry error", err)
	}
	txn.Rollback()
	if got := readAll(t, db); got != "k=theirs" {
		t.Errorf("data is %q", got)
	}
}

// Run must notice a conflict even if fn reports it as some error of its own.
func TestRunRetriesWhenTheConflictIsDisguised(t *testing.T) {
	db := newDB(t, newServer(t))
	attempts := 0
	err := db.Run(testContext(t), snapshot, func(ctx context.Context, txn *Txn) error {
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
	db := newDB(t, newServer(t))
	refused := errors.New("insufficient funds")
	attempts := 0
	err := db.Run(testContext(t), serializable, func(ctx context.Context, txn *Txn) error {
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
	s := newServer(t)
	fast := NewDB(s, newClock(200*time.Millisecond))
	t.Cleanup(fast.Close)
	for i := range 5 {
		// A new gateway each time, or it would learn the time from the first answer.
		slow := NewDB(s, newClock(-200*time.Millisecond))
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
	db := newDB(t, newServer(t))
	txn := db.Begin(serializable)
	txn.meta.Priority = 1 << 30
	mustPut(t, txn, "k", "slow")

	impatient := db.Begin(serializable)
	impatient.meta.Priority = 0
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
	Sender
	deliver func(ctx context.Context, next Sender, req *pb.BatchRequest) (*pb.BatchResponse, error)
}

func (i interceptor) Batch(ctx context.Context, req *pb.BatchRequest) (*pb.BatchResponse, error) {
	return i.deliver(ctx, i.Sender, req)
}

// The answers to a write and to the commit are lost, so both are repeated. Long after
// the transaction has ended the network delivers the first copies once more. They must
// not bring back a value the transaction itself had overwritten.
func TestStragglersCannotReviveFinishedTransaction(t *testing.T) {
	s := newServer(t)
	var copies []*pb.BatchRequest
	db := newDB(t, interceptor{s, func(ctx context.Context, next Sender, req *pb.BatchRequest) (*pb.BatchResponse, error) {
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
	db.cleanup.Wait()

	if len(copies) != 2 {
		t.Fatalf("precondition: %d answers were lost, want 2", len(copies))
	}
	for _, req := range copies {
		if _, err := s.Batch(testContext(t), req); err != nil {
			t.Fatal(err)
		}
	}
	if got := readAll(t, newDB(t, s)); got != "k=second" {
		t.Errorf("the data is %q, want k=second", got)
	}
}

// The network loses answers and delivers requests again later, out of order. Every
// transaction must still take effect exactly once.
func TestLostAnswersAndStragglers(t *testing.T) {
	t.Parallel()
	s := newServer(t)
	var lost atomic.Int64
	var stragglers sync.WaitGroup
	db := newDB(t, interceptor{s, func(ctx context.Context, next Sender, req *pb.BatchRequest) (*pb.BatchResponse, error) {
		if rand.IntN(4) == 0 {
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
		return next.Batch(ctx, req)
	}})

	const workers, each, numKeys = 6, 5, 3
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for i := range each {
				if err := db.Run(testContext(t), serializable, func(ctx context.Context, txn *Txn) error {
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
	stragglers.Wait()
	sum := 0
	reader := newDB(t, s).Begin(serializable)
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
}

// Each transaction reads some lists and appends its number to some of them. The
// final lists give the order of all writes, and what each transaction read gives its
// place among them. The history is serializable if and only if the dependencies
// that follow have no cycle.
func TestHistoryIsSerializable(t *testing.T) {
	t.Parallel()
	db := newDB(t, newServer(t))
	const numTxns, concurrency, numKeys = 100, 50, 12

	type txnLog struct {
		reads  map[int]string // key -> list as read
		writes []int
	}
	logs := make([]txnLog, numTxns)
	var next atomic.Int64
	var wg sync.WaitGroup
	for range concurrency {
		wg.Go(func() {
			for i := int(next.Add(1)) - 1; i < numTxns; i = int(next.Add(1)) - 1 {
				chosen := rand.Perm(numKeys)
				err := db.Run(testContext(t), serializable, func(ctx context.Context, txn *Txn) error {
					// Reads three lists, and appends to one or two of them.
					entry := txnLog{reads: map[int]string{}, writes: chosen[:1+i%2]}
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
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()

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
	final := db.Begin(serializable)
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
}
