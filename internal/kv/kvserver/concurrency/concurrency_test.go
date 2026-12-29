package concurrency

import (
	"context"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
)

func reads(start, end string) Access {
	return Access{Span: keys.Span{Start: []byte(start), End: []byte(end)}}
}

func writes(start, end string) Access {
	a := reads(start, end)
	a.Write = true
	return a
}

// blocks reports whether a request for second has to wait while first is held.
func blocks(t *testing.T, first, second Access) bool {
	t.Helper()
	var l Latches
	held, err := l.Acquire(context.Background(), []Access{first})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	got, err := l.Acquire(ctx, []Access{second})
	if err != nil {
		held.Release()
		return true
	}
	got.Release()
	held.Release()
	return false
}

func TestLatchConflicts(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, second Access
		want          bool
	}{
		{"two reads", reads("a", "z"), reads("a", "z"), false},
		{"write then read", writes("b", "c"), reads("a", "z"), true},
		{"read then write", reads("a", "z"), writes("b", "c"), true},
		{"two writes", writes("a", "c"), writes("b", "d"), true},
		{"neighbours", writes("a", "b"), writes("b", "c"), false},
		{"no end", writes("a", ""), reads("x", "y"), true},
		{"before one without end", writes("b", ""), reads("a", "b"), false},
	} {
		if got := blocks(t, tc.first, tc.second); got != tc.want {
			t.Errorf("%s: blocks = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// Requests hold several random latches while touching unsynchronized state, so the
// race detector notices if two conflicting ones ever overlap. Finishing at all
// shows that they do not deadlock.
func TestLatchesSerializeConflictingRequests(t *testing.T) {
	const numKeys = 8
	var l Latches
	var state, want [numKeys]int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(i), 0))
			for range 300 {
				a, b, c := rng.IntN(numKeys), rng.IntN(numKeys), rng.IntN(numKeys)
				point := func(k int, write bool) Access {
					return Access{Span: keys.Point([]byte{byte(k)}), Write: write}
				}
				g, err := l.Acquire(context.Background(), []Access{point(a, true), point(b, true), point(c, false)})
				if err != nil {
					t.Error(err)
					return
				}
				state[a]++
				state[b]++
				_ = state[c]
				g.Release()
				mu.Lock()
				want[a]++
				want[b]++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if state != want {
		t.Errorf("updates were lost: %v, want %v", state, want)
	}
	if len(l.guards) != 0 {
		t.Errorf("%d guards were left behind", len(l.guards))
	}
}

func TestGivingUpOnALatchUnblocksLaterRequests(t *testing.T) {
	var l Latches
	reader, _ := l.Acquire(context.Background(), []Access{reads("a", "b")})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, err := l.Acquire(ctx, []Access{writes("a", "b")}); err == nil {
		t.Fatal("a write got past a held read latch")
	}
	// The writer is gone, so another reader has nobody to wait for.
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	second, err := l.Acquire(ctx, []Access{reads("a", "b")})
	if err != nil {
		t.Fatalf("blocked by a request that has given up: %v", err)
	}
	second.Release()
	reader.Release()
}

func TestLockTableWakesOnlyWaitersOfTheReleasedKey(t *testing.T) {
	var locks LockTable
	a1, a2, b := locks.Wait([]byte("a")), locks.Wait([]byte("a")), locks.Wait([]byte("b"))
	locks.Release([]byte("a"))
	for _, c := range []<-chan struct{}{a1, a2} {
		select {
		case <-c:
		default:
			t.Error("a waiter for the released key is still waiting")
		}
	}
	select {
	case <-b:
		t.Error("a waiter for another key was woken")
	default:
	}
	select {
	case <-locks.Wait([]byte("a")):
		t.Error("a new waiter was woken by a release from before it came")
	default:
	}
}
