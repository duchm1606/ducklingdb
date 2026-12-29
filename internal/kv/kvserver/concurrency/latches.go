// Package concurrency decides which requests on a leader may run at the same time.
//
// Latches keep requests apart for as long as one of them executes, which is
// milliseconds. Locks are held by transactions, for as long as those run, and
// take the form of write intents in the engine; this package only keeps track of
// who is waiting for them to go away.
package concurrency

import (
	"context"
	"slices"
	"sync"

	"github.com/duchm1606/ducklingdb/internal/keys"
)

// Access is a span of keys a request reads or writes.
type Access struct {
	keys.Span
	Write bool
}

// Latches makes requests with conflicting accesses run one after the other, in
// order of arrival. Two accesses conflict if they overlap and one of them writes.
type Latches struct {
	mu     sync.Mutex
	guards []*Guard // held or waiting, in order of arrival
}

// Guard is a request's hold on its latches.
type Guard struct {
	owner    *Latches
	accesses []Access
	released chan struct{}
}

// Acquire waits until no earlier request conflicts with accesses. The caller must
// release the guard it gets.
//
// It claims all accesses at once. Requests therefore only ever wait for earlier
// ones, and cannot deadlock.
func (l *Latches) Acquire(ctx context.Context, accesses []Access) (*Guard, error) {
	g := &Guard{owner: l, accesses: accesses, released: make(chan struct{})}

	l.mu.Lock()
	var earlier []*Guard
	for _, other := range l.guards {
		if g.conflictsWith(other) {
			earlier = append(earlier, other)
		}
	}
	l.guards = append(l.guards, g)
	l.mu.Unlock()

	for _, other := range earlier {
		select {
		case <-other.released:
		case <-ctx.Done():
			g.Release()
			return nil, context.Cause(ctx)
		}
	}
	return g, nil
}

// Release lets later requests proceed. It must be called exactly once.
func (g *Guard) Release() {
	g.owner.mu.Lock()
	defer g.owner.mu.Unlock()
	i := slices.Index(g.owner.guards, g)
	g.owner.guards = slices.Delete(g.owner.guards, i, i+1)
	close(g.released)
}

func (g *Guard) conflictsWith(other *Guard) bool {
	for _, a := range g.accesses {
		for _, b := range other.accesses {
			if (a.Write || b.Write) && a.Overlaps(b.Span) {
				return true
			}
		}
	}
	return false
}
