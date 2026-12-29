package tscache

import (
	"bytes"
	"math/rand/v2"
	"testing"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/storage/mvcc"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
)

func at(wall int64) hlc.Timestamp { return hlc.Timestamp{WallTime: wall} }

func span(start, end string) keys.Span { return keys.Span{Start: []byte(start), End: []byte(end)} }

var (
	alice = mvcc.TxnID{1}
	bob   = mvcc.TxnID{2}
)

func TestScanCoversKeysThatDoNotExistYet(t *testing.T) {
	c := New(at(10), 100)
	c.Add(span("b", "d"), Read{Timestamp: at(50)})
	for key, want := range map[string]int64{"a": 10, "b": 50, "c": 50, "czzz": 50, "d": 10} {
		if got := c.Max(keys.Point([]byte(key))).Timestamp; got != at(want) {
			t.Errorf("%s: last read at %v, want %d", key, got, want)
		}
	}
}

func TestSoleReaderIsRemembered(t *testing.T) {
	key := keys.Point([]byte("k"))
	c := New(at(10), 100)
	c.Add(key, Read{at(20), alice})
	if got := c.Max(key).Txn; got != alice {
		t.Errorf("owner = %v, want alice", got)
	}
	c.Add(key, Read{at(20), bob})
	if got := c.Max(key).Txn; !got.IsZero() {
		t.Errorf("owner = %v, but two transactions read at that timestamp", got)
	}
	c.Add(key, Read{at(30), bob})
	c.Add(key, Read{at(25), alice})
	if got := c.Max(key); got != (Read{at(30), bob}) {
		t.Errorf("latest read = %v, want bob's at 30", got)
	}
}

// Compares the cache against a plain list of all reads.
func TestAgreesWithListOfReads(t *testing.T) {
	type entry struct {
		span keys.Span
		read Read
	}
	for _, maxSteps := range []int{1 << 20, 8} {
		rng := rand.New(rand.NewPCG(1, uint64(maxSteps)))
		randomSpan := func() keys.Span {
			key := func() []byte { return []byte{'a' + byte(rng.IntN(26))} }
			switch a, b := key(), key(); {
			case rng.IntN(10) == 0:
				return keys.Span{Start: a}
			case bytes.Compare(a, b) < 0:
				return keys.Span{Start: a, End: b}
			default:
				return keys.Point(a)
			}
		}
		c := New(at(100), maxSteps)
		var all []entry
		for i := range 5000 {
			if rng.IntN(2) == 0 {
				e := entry{randomSpan(), Read{at(90 + int64(i)/10 + rng.Int64N(50)), mvcc.TxnID{byte(rng.IntN(3))}}}
				c.Add(e.span, e.read)
				all = append(all, e)
				continue
			}
			probe, want, readers := randomSpan(), at(100), map[mvcc.TxnID]bool{{}: true}
			for _, e := range all {
				if !e.span.Overlaps(probe) || e.read.Timestamp.Less(want) {
					continue
				}
				if want.Less(e.read.Timestamp) {
					want, readers = e.read.Timestamp, map[mvcc.TxnID]bool{}
				}
				readers[e.read.Txn] = true
			}
			got := c.Max(probe)
			if got.Timestamp.Less(want) {
				t.Fatalf("step %d: %v was read at %v, the cache says %v", i, probe, want, got.Timestamp)
			}
			if got.Timestamp == want && !got.Txn.IsZero() && (len(readers) != 1 || !readers[got.Txn]) {
				t.Fatalf("step %d: the cache attributes %v to %v alone, readers were %v", i, probe, got.Txn, readers)
			}
			if maxSteps == 1<<20 && got.Timestamp != want {
				t.Fatalf("step %d: %v was read at %v, the cache says %v although nothing was evicted", i, probe, want, got.Timestamp)
			}
		}
		if len(c.steps) > maxSteps {
			t.Errorf("the cache has grown to %d steps, limit %d", len(c.steps), maxSteps)
		}
	}
}
