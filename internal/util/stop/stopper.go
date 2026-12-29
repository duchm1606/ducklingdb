package stop

import (
	"context"
	"sync"
)

// Stopper ends the background work of a node.
type Stopper struct {
	mu     sync.Mutex
	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc
}

func NewStopper() *Stopper {
	s := &Stopper{}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	return s
}

// RunWorker runs f in the background, unless the stopper has stopped. f must return soon
// after that.
func (s *Stopper) RunWorker(f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx.Err() == nil {
		s.wg.Go(f)
	}
}

// Context ends when the stopper stops.
func (s *Stopper) Context() context.Context { return s.ctx }

// ShouldStop is closed when the stopper stops.
func (s *Stopper) ShouldStop() <-chan struct{} { return s.ctx.Done() }

// Stop tells all workers to end, and waits until they have.
func (s *Stopper) Stop() {
	s.mu.Lock()
	s.cancel()
	s.mu.Unlock()
	s.wg.Wait()
}
