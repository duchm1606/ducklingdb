package server

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/kv/txncoord"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
)

const (
	numAccounts    = 8
	initialBalance = 100
)

func accountKey(i int) []byte { return fmt.Appendf(nil, "account-%d", i) }

// balances reads all accounts within txn.
func balances(ctx context.Context, txn *txncoord.Txn) ([]int, error) {
	rows, err := txn.Scan(ctx, []byte("account-"), []byte("account."), 0)
	if err != nil {
		return nil, err
	}
	out := make([]int, len(rows))
	for i, row := range rows {
		if out[i], err = strconv.Atoi(string(row.Value.GetRawBytes())); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func sum(values []int) int {
	total := 0
	for _, v := range values {
		total += v
	}
	return total
}

// Clients of every node move money between accounts while one leader after another
// goes down. Meanwhile the ranges that hold the accounts are split again and again. The
// money must be conserved at any moment anyone looks. And afterwards the balances must be
// exactly what the transfers add up to, where each of them left a line in a ledger: once if
// it was acknowledged, and never if it failed.
func TestTransfersKeepTheirSumWhileLeadersGoDown(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, NodeConfig{MaxRangeBytes: 2 << 10})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	if err := c.nodes[0].DB().Run(ctx, pb.Isolation_SERIALIZABLE, func(ctx context.Context, txn *txncoord.Txn) error {
		for i := range numAccounts {
			if err := txn.Put(ctx, accountKey(i), []byte(strconv.Itoa(initialBalance))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var dbs [3]atomic.Pointer[txncoord.DB] // nil while the node is down
	for i, n := range c.nodes {
		dbs[i].Store(n.DB())
	}
	var stop atomic.Bool
	var clients sync.WaitGroup

	type result struct {
		line string
		err  error
	}
	var mu sync.Mutex
	results := map[string]result{} // by ledger key
	var transfers, audits atomic.Int64

	transfer := func(ctx context.Context, txn *txncoord.Txn, ledger, line string, from, to, amount int) error {
		for _, move := range []struct{ account, change int }{{from, -amount}, {to, amount}} {
			value, err := txn.Get(ctx, accountKey(move.account))
			if err != nil {
				return err
			}
			balance, err := strconv.Atoi(string(value))
			if err != nil {
				return err
			}
			if err := txn.Put(ctx, accountKey(move.account), []byte(strconv.Itoa(balance+move.change))); err != nil {
				return err
			}
		}
		return txn.Put(ctx, []byte(ledger), []byte(line))
	}
	for w := range 6 {
		clients.Go(func() {
			for i := 0; !stop.Load(); i++ {
				db := dbs[w%len(dbs)].Load()
				if db == nil {
					time.Sleep(10 * time.Millisecond)
					continue
				}
				pick := rand.Perm(numAccounts)
				from, to, amount := pick[0], pick[1], 1+rand.IntN(20)
				ledger, line := fmt.Sprintf("ledger-%d-%05d", w, i), fmt.Sprintf("%d %d %d", from, to, amount)
				err := db.Run(ctx, pb.Isolation_SERIALIZABLE, func(ctx context.Context, txn *txncoord.Txn) error {
					return transfer(ctx, txn, ledger, line, from, to, amount)
				})
				mu.Lock()
				results[ledger] = result{line, err}
				mu.Unlock()
				if err == nil {
					transfers.Add(1)
				} else if ctx.Err() != nil {
					return
				}
			}
		})
	}
	for a, isolation := range []pb.Isolation{pb.Isolation_SERIALIZABLE, pb.Isolation_SNAPSHOT} {
		clients.Go(func() {
			for i := a; !stop.Load(); i++ {
				db := dbs[i%len(dbs)].Load()
				if db == nil {
					continue
				}
				var seen []int
				err := db.Run(ctx, isolation, func(ctx context.Context, txn *txncoord.Txn) (err error) {
					seen, err = balances(ctx, txn)
					return err
				})
				if err == nil {
					audits.Add(1)
					if got := sum(seen); len(seen) != numAccounts || got != numAccounts*initialBalance {
						t.Errorf("%s audit %d: balances %v add up to %d", isolation, i, seen, got)
						return
					}
				}
				time.Sleep(5 * time.Millisecond)
			}
		})
	}

	progress := func(when string) {
		t.Helper()
		targetTransfers, targetAudits := transfers.Load()+15, audits.Load()+5
		for deadline := time.Now().Add(time.Minute); transfers.Load() < targetTransfers || audits.Load() < targetAudits; time.Sleep(10 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%s: no progress; %d transfers and %d audits so far", when, transfers.Load(), audits.Load())
			}
		}
	}
	defer func() { stop.Store(true); cancel(); clients.Wait() }()
	progress("at the start")
	for round := range 3 {
		down := c.leader()
		dbs[down].Store(nil)
		c.stop(down)
		progress(fmt.Sprintf("round %d, node %d down", round, down+1))
		c.start(down)
		dbs[down].Store(c.nodes[down].DB())
		progress(fmt.Sprintf("round %d, node %d back", round, down+1))
	}
	stop.Store(true)
	clients.Wait()

	want := make([]int, numAccounts)
	for i := range want {
		want[i] = initialBalance
	}
	var got []int
	ledger := map[string]string{}
	if err := c.nodes[1].DB().Run(ctx, pb.Isolation_SERIALIZABLE, func(ctx context.Context, txn *txncoord.Txn) (err error) {
		if got, err = balances(ctx, txn); err != nil {
			return err
		}
		rows, err := txn.Scan(ctx, []byte("ledger-"), []byte("ledger."), 0)
		for _, row := range rows {
			ledger[string(row.Key)] = string(row.Value.GetRawBytes())
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for key, line := range ledger {
		var from, to, amount int
		if _, err := fmt.Sscan(line, &from, &to, &amount); err != nil {
			t.Fatalf("%s holds %q: %v", key, line, err)
		}
		want[from] -= amount
		want[to] += amount
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("balances are %v, the ledger adds up to %v", got, want)
	}
	unknown := 0
	for key, r := range results {
		line, found := ledger[key]
		switch {
		case r.err == nil && line != r.line:
			t.Errorf("%s was acknowledged, but the ledger has %q instead of %q", key, line, r.line)
		case errors.Is(r.err, txncoord.ErrAmbiguousCommit):
			unknown++
		case r.err != nil && found:
			t.Errorf("%s took effect although it was reported to have failed: %v", key, r.err)
		}
	}
	t.Logf("%d transfers acknowledged, %d of unknown outcome, %d audits", transfers.Load(), unknown, audits.Load())
	c.waitForIdenticalState()

	// All of this is worth little if the accounts were on the same range.
	holders := map[int64]bool{}
	ranges := c.nodes[1].store.Replicas()
	for _, r := range ranges {
		for i := range numAccounts {
			if desc := r.Descriptor(); desc.Span().Contains(accountKey(i)) {
				holders[desc.RangeId] = true
			}
		}
	}
	if len(holders) < 3 {
		t.Errorf("the accounts were on %d ranges in the end, want at least 3", len(holders))
	}
	t.Logf("there are %d ranges, and accounts on %d of them", len(ranges), len(holders))
}
