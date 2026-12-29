// Package tscache remembers up to which timestamp each part of the keyspace has
// been read.
//
// A committed write must not change the result of a read that has already been
// answered. The leader therefore looks up every write here and moves it above the
// latest read of the same keys.
package tscache

import (
	"bytes"
	"slices"
	"sort"
	"sync"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/storage/mvcc"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
)

// Read is the latest read of some key.
type Read struct {
	Timestamp hlc.Timestamp
	// Txn is the only transaction that read at Timestamp, or zero if there may
	// have been others. A transaction's own reads do not restrict its writes;
	// without this exception, one that reads a key before writing it would always
	// be pushed by itself.
	Txn mvcc.TxnID
}

// later returns the read that restricts writes more.
func later(a, b Read) Read {
	switch {
	case a.Timestamp.Less(b.Timestamp):
		return b
	case a.Timestamp.Equal(b.Timestamp) && a.Txn != b.Txn:
		return Read{Timestamp: a.Timestamp}
	default:
		return a
	}
}

// Cache maps every key to its latest read. It is exact for recent reads and errs
// on the late side for older ones: when it grows too large it forgets which keys
// they touched, and treats the whole keyspace as read at that time.
//
// Cache is safe for concurrent use.
type Cache struct {
	mu       sync.Mutex
	floor    hlc.Timestamp
	steps    []step // sorted by start; the first one starts at the empty key
	maxSteps int
}

// step says that all keys from start up to the next step were last read at read.
type step struct {
	start []byte
	read  Read
}

// New returns a cache that treats all keys as read at floor.
func New(floor hlc.Timestamp, maxSteps int) *Cache {
	return &Cache{
		floor:    floor,
		steps:    []step{{read: Read{Timestamp: floor}}},
		maxSteps: maxSteps,
	}
}

// Add records that span was read.
func (c *Cache) Add(span keys.Span, read Read) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if read.Timestamp.LessEq(c.floor) {
		return
	}
	from, to := c.split(span.Start), len(c.steps)
	if len(span.End) > 0 {
		to = c.split(span.End)
	}
	for i := from; i < to; i++ {
		c.steps[i].read = later(c.steps[i].read, read)
	}
	if len(c.steps) > c.maxSteps {
		c.forget()
	}
}

// Max returns the latest read of any key in span.
func (c *Cache) Max(span keys.Span) Read {
	c.mu.Lock()
	defer c.mu.Unlock()

	i := c.find(span.Start)
	latest := c.steps[i].read
	for i++; i < len(c.steps); i++ {
		if len(span.End) > 0 && bytes.Compare(c.steps[i].start, span.End) >= 0 {
			break
		}
		latest = later(latest, c.steps[i].read)
	}
	return latest
}

// find returns the index of the step that covers key.
func (c *Cache) find(key []byte) int {
	return sort.Search(len(c.steps), func(i int) bool {
		return bytes.Compare(c.steps[i].start, key) > 0
	}) - 1
}

// split makes a step start at key and returns its index.
func (c *Cache) split(key []byte) int {
	i := c.find(key)
	if bytes.Equal(c.steps[i].start, key) {
		return i
	}
	c.steps = slices.Insert(c.steps, i+1, step{start: bytes.Clone(key), read: c.steps[i].read})
	return i + 1
}

// forget raises the floor until at most half of the allowed steps are left.
func (c *Cache) forget() {
	for len(c.steps) > max(1, c.maxSteps/2) {
		var above []hlc.Timestamp
		for _, s := range c.steps {
			if c.floor.Less(s.read.Timestamp) {
				above = append(above, s.read.Timestamp)
			}
		}
		if len(above) > 0 {
			slices.SortFunc(above, hlc.Timestamp.Compare)
			c.floor = above[len(above)/2]
		}
		for i := range c.steps {
			if c.steps[i].read.Timestamp.LessEq(c.floor) {
				c.steps[i].read = Read{Timestamp: c.floor}
			}
		}
		c.steps = slices.CompactFunc(c.steps, func(a, b step) bool { return a.read == b.read })
	}
}
