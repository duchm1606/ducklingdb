package concurrency

import "sync"

// LockTable holds the requests that wait for a transaction to release a key.
type LockTable struct {
	mu      sync.Mutex
	waiting map[string]chan struct{}
}

// Wait returns a channel that is closed the next time key is released.
//
// To not miss that moment, call it while still holding the latches under which
// the lock was found: releasing one requires a write latch.
func (t *LockTable) Wait(key []byte) <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	c, ok := t.waiting[string(key)]
	if !ok {
		if t.waiting == nil {
			t.waiting = make(map[string]chan struct{})
		}
		c = make(chan struct{})
		t.waiting[string(key)] = c
	}
	return c
}

// Release wakes everyone waiting for key. They try again from the start, so if
// one of them locks the key, the others find that out and wait for it in turn.
func (t *LockTable) Release(key []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c, ok := t.waiting[string(key)]; ok {
		close(c)
		delete(t.waiting, string(key))
	}
}
