package lsm

import (
	"bytes"
	"math/rand/v2"
	"sync/atomic"
)

const maxMemTableLevel = 16

// MemTable is the in-memory buffer that takes all writes until it is large enough to
// be flushed to an SSTable. It is a skip list, sorted by key.
//
// A node never changes once it is in the list, and none is ever removed. Overwriting or
// deleting a key adds another version of it, which is found first because the versions
// of a key are sorted from the newest to the oldest. All that a write changes is the
// links to the new node, one atomic store each. This allows readers to go on without a
// lock while a single writer is at work, and an iterator to have a stable view for free:
// it just skips versions that are newer than itself.
//
// Writes, and Get, have to be synchronized with other writes by the caller.
type MemTable struct {
	head   *memNode // sorts before every key
	seq    uint64   // of the newest version
	length int
	size   int
	frozen bool
}

type memNode struct {
	key       []byte
	value     []byte
	tombstone bool
	seq       uint64
	// next[i] is the next node that is at least i+1 levels high. The higher levels skip
	// ever more nodes, so that a search takes a logarithmic number of steps.
	next []atomic.Pointer[memNode]
}

func NewMemTable() *MemTable {
	return &MemTable{head: &memNode{next: make([]atomic.Pointer[memNode], maxMemTableLevel)}}
}

func randomLevel() int {
	level := 1
	for level < maxMemTableLevel && rand.IntN(2) == 1 {
		level++
	}
	return level
}

// before returns the last node with a key less than key. If path is given, it receives
// the last such node of each level.
func (m *MemTable) before(key []byte, path *[maxMemTableLevel]*memNode) *memNode {
	x := m.head
	for level := maxMemTableLevel - 1; level >= 0; level-- {
		for next := x.next[level].Load(); next != nil && bytes.Compare(next.key, key) < 0; next = x.next[level].Load() {
			x = next
		}
		if path != nil {
			path[level] = x
		}
	}
	return x
}

func (m *MemTable) add(key, value []byte, tombstone bool) {
	if m.frozen {
		panic("lsm: write to a frozen MemTable")
	}
	var path [maxMemTableLevel]*memNode
	older := m.before(key, &path).next[0].Load()
	if older == nil || !bytes.Equal(older.key, key) {
		m.length++
	}
	m.size += len(key) + len(value)
	m.seq++
	node := &memNode{key: key, value: value, tombstone: tombstone, seq: m.seq,
		next: make([]atomic.Pointer[memNode], randomLevel())}
	// From the bottom up, so that whoever finds the node at some level can go on from
	// there at all lower ones.
	for level := range node.next {
		node.next[level].Store(path[level].next[level].Load())
		path[level].next[level].Store(node)
	}
}

// Put sets the value of key. The MemTable keeps both slices.
func (m *MemTable) Put(key, value []byte) { m.add(key, value, false) }

// Delete marks key as deleted. The mark is needed even if the MemTable does not contain
// the key, to hide it in older SSTables.
func (m *MemTable) Delete(key []byte) { m.add(key, nil, true) }

// Get retrieves the value for a key from the MemTable.
//
// If the key does not exist, it returns (nil, false, false).
// If the key exists and is a tombstone, it returns (nil, true, true).
// If the key exists and is a live value, it returns (value, true, false).
func (m *MemTable) Get(key []byte) (value []byte, found, tombstone bool) {
	node := m.before(key, nil).next[0].Load()
	if node == nil || !bytes.Equal(node.key, key) {
		return nil, false, false
	}
	return node.value, true, node.tombstone
}

// applyEntriesToMemTable replays a slice of entries into a MemTable.
func applyEntriesToMemTable(mem *MemTable, entries []Entry) {
	for _, entry := range entries {
		switch entry.Op {
		case OpPut:
			mem.Put(entry.Key, entry.Value)
		case OpDelete:
			mem.Delete(entry.Key)
		}
	}
}

// Freeze makes sure that nothing is written any more, because the MemTable is about to
// be replaced by an SSTable. It can still be read.
func (m *MemTable) Freeze()        { m.frozen = true }
func (m *MemTable) IsFrozen() bool { return m.frozen }

// Size returns the number of bytes in all keys and values, including old versions.
func (m *MemTable) Size() int { return m.size }

// Len returns the number of different keys.
func (m *MemTable) Len() int { return m.length }

// MemTableIterator iterates over the state of a MemTable at the time the iterator was
// created. The table may be written to in the meantime.
type MemTableIterator struct {
	mem  *MemTable
	seq  uint64 // the newest version it can see
	curr *memNode
}

// NewIterator has to be synchronized with writes, but using the iterator does not.
func (m *MemTable) NewIterator() *MemTableIterator {
	return &MemTableIterator{mem: m, seq: m.seq}
}

// settle moves to the first version at or after node that the iterator can see. If node
// is the newest version of its key, that is the right one.
func (it *MemTableIterator) settle(node *memNode) bool {
	for node != nil && node.seq > it.seq {
		node = node.next[0].Load()
	}
	it.curr = node
	return node != nil
}

func (it *MemTableIterator) Seek(key []byte) bool {
	return it.settle(it.mem.before(key, nil).next[0].Load())
}

func (it *MemTableIterator) Next() bool {
	if it.curr == nil {
		return false
	}
	node := it.curr.next[0].Load()
	for node != nil && bytes.Equal(node.key, it.curr.key) {
		node = node.next[0].Load()
	}
	return it.settle(node)
}

func (it *MemTableIterator) Prev() bool {
	if it.curr == nil {
		return false
	}
	for key := it.curr.key; ; {
		oldest := it.mem.before(key, nil) // version of the previous key
		if oldest == it.mem.head {
			it.curr = nil
			return false
		}
		if oldest.seq <= it.seq {
			return it.Seek(oldest.key)
		}
		key = oldest.key
	}
}

func (it *MemTableIterator) Valid() bool       { return it.curr != nil }
func (it *MemTableIterator) Key() []byte       { return it.curr.key }
func (it *MemTableIterator) Value() []byte     { return it.curr.value }
func (it *MemTableIterator) IsTombstone() bool { return it.curr.tombstone }
func (it *MemTableIterator) Close()            {}
