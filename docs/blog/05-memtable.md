# The MemTable: Where Writes Land First

*Every write to DucklingDB hits the MemTable before anything else. In DucklingDB, that MemTable is a skip list — a probabilistic ordered structure that keeps the mutable top layer of the LSM Tree fast, sorted, and ready to flush.*

> **DucklingDB Blog Series — Phase A: KV Fundamentals**
> [01: 9 Design Decisions](01-storage-foundation-design.md) | [02: Engine Interface](02-engine-interface.md) | [03: Entry Encoding](03-entry-encoding.md) | [04: Write-Ahead Log](04-write-ahead-log.md) | **05: MemTable** | [06: Basic KV](06-basic-kv.md)

---

In the [last post](04-write-ahead-log.md), we built the WAL — the append-only file that makes writes durable. But the WAL is a sequential log. If you want to find key `"user:alice"`, you'd have to scan the entire file. That's O(n) and completely unacceptable for a database.

The MemTable solves this. It's an in-memory sorted data structure that absorbs all incoming writes and supports expected O(log n) point lookups, ordered iteration, and — critically — tombstones for deletes.

---

## The Problem

Why not just use a Go `map[string][]byte`?

The book does exactly this in step 0103:

```go
// Book's KV (0105/kv.go)
type KV struct {
    log Log
    mem map[string][]byte  // unsorted hash map
}
```

A hash map gives O(1) point lookups, which seems great. But it fails at two things a database needs:

**1. Ordered iteration.** When the MemTable is flushed to an SSTable, the data must be sorted. A hash map has no order — you'd need to sort all keys at flush time. That's O(n log n) for every flush.

More importantly, range scans (`SELECT * FROM users WHERE name >= 'A' AND name < 'C'`) need to iterate keys in order. A hash map can't do this without collecting and sorting first.

**2. The LSM merge.** The merge iterator (Phase B) combines sorted streams from the MemTable and SSTables. If the MemTable isn't sorted, it can't participate in the merge. You'd need a separate sort step, which defeats the purpose of the LSM Tree's "always-sorted" invariant.

An ordered data structure gives us:
- expected O(log n) point lookups
- O(n) ordered iteration by walking the structure
- sorted output for SSTable flushing
- merge-ready input for the merge iterator

---

## How Real Databases Do It

### Data Structure Choices

| Database | MemTable Structure | Why |
|----------|-------------------|-----|
| **LevelDB** | Skip list | Lock-free concurrent reads; O(log n) everything |
| **RocksDB** | Skip list (default), hash skip list, hash linked list, vector | Configurable per column family |
| **Pebble** | Arena-based skip list (`arenaskl`) | Lock-free; arena allocation reduces GC pressure |
| **The book** | Sorted slice + binary search (`SortedArray`, step 0603) | Simplest correct implementation |
| **DucklingDB** | Skip list | Ordered mutable MemTable with tombstone support |

The skip list is the industry standard for production MemTables because it supports ordered mutation and efficient iteration without forcing O(n) insertion. In many real systems it also supports lock-free or low-contention reads.

Pebble's `arenaskl` goes further: all skip list nodes are allocated from a contiguous byte slice (arena), which avoids individual heap allocations and reduces garbage collector pressure. This is a production optimization that we don't need.

### The Book's SortedArray vs Our Skip List

The book extracts a `SortedArray` type that stores keys and values in parallel sorted slices. We keep the same external MemTable semantics — ordered keys, tombstones, iterator support — but implement them with a skip list instead of a slice.

```go
// Book's SortedArray (0603/sorted_array.go)
type SortedArray struct {
    keys [][]byte
    vals [][]byte
}

func (arr *SortedArray) Set(key, val []byte) (updated bool, err error) {
    idx, ok := slices.BinarySearchFunc(arr.keys, key, bytes.Compare)
    if ok {
        arr.vals[idx] = val  // overwrite
    } else {
        arr.keys = slices.Insert(arr.keys, idx, key)
        arr.vals = slices.Insert(arr.vals, idx, val)
    }
    return updated, nil
}

func (arr *SortedArray) Del(key []byte) (deleted bool, err error) {
    if idx, ok := slices.BinarySearchFunc(arr.keys, key, bytes.Compare); ok {
        arr.keys = slices.Delete(arr.keys, idx, idx+1)
        arr.vals = slices.Delete(arr.vals, idx, idx+1)
        return true, nil
    }
    return false, nil
}
```

Notice something critical: **the book's `Del` removes the entry entirely.** The key and value are deleted from the slices. This works for the book's design at step 0603, but it's wrong for an LSM Tree.

---

## Why Tombstones Matter

This is the most important concept in this post, and the biggest departure from the book's approach.

In an LSM Tree, the MemTable is not the only place data lives. Older data exists in SSTables on disk. When you delete a key from the MemTable, you're only removing it from memory — the old value is still sitting in an SSTable.

```
Without tombstone (WRONG):

  MemTable:    (no entry for "name")        ← deleted from MemTable
  SSTable L0:  "name" = "Alice"             ← still here!

  Get("name"):
    1. Check MemTable → miss
    2. Check SSTable L0 → "Alice" found!
    3. Return "Alice"    ← BUG: key was supposed to be deleted!
```

```
With tombstone (CORRECT):

  MemTable:    "name" = TOMBSTONE           ← delete marker
  SSTable L0:  "name" = "Alice"             ← still here, but shadowed

  Get("name"):
    1. Check MemTable → found tombstone
    2. Key is deleted. Stop.
    3. Return ErrKeyNotFound   ← correct!
```

A **tombstone** is a special entry that says "this key was deleted." It participates in the sort order, shows up in iteration, and blocks older values from leaking through. Tombstones are eventually cleaned up during compaction (Phase B) when we're sure there are no older values to shadow.

The book adds tombstone support later (step 0603 has a `Deleted()` method on the iterator), but the `SortedArray.Del()` still physically removes entries. We take a different approach: our MemTable never removes entries. A delete writes a tombstone. This is consistent from the start.

---

## Our Design

### The MemTable Struct

```go
package lsm

type MemTable struct {
    head   *memNode
    tail   *memNode
    level  int
    length int
    size   int  // approximate byte size of all entries
    frozen bool // true after Freeze() — no more writes allowed
}

type memNode struct {
    key       []byte
    value     []byte
    tombstone bool
    backward  *memNode
    levels    []memLevel
}

type memLevel struct {
    forward *memNode
}
```

Each node stores the key, value, tombstone state, a backward pointer on level 0, and a variable-height tower of forward pointers. The list is ordered lexicographically by key. The head node has the maximum height; real nodes get a random height when inserted.

### Put: Search, Then Splice

```go
func (m *MemTable) Put(key, value []byte) {
    update, found := m.findPath(key)
    if found != nil {
        old := found.value
        found.value = value
        found.tombstone = false
        m.size += len(value) - len(old)
        return
    }

    level := randomLevel()
    node := newMemNode(level, key, value, false)
    m.insertNode(node, update)
    m.size += len(key) + len(value)
}
```

The important point is not the helper names — it is the algorithm. We traverse from the highest populated level downward, recording the predecessor node at each level. If the key already exists, we overwrite in place. If not, we allocate a new node with a random height and splice it into the recorded predecessor chain.

### Delete: Write a Tombstone

```go
func (m *MemTable) Delete(key []byte) {
    update, found := m.findPath(key)
    if found != nil {
        m.size -= len(found.value)
        found.value = nil
        found.tombstone = true
        return
    }

    node := newMemNode(randomLevel(), key, nil, true)
    m.insertNode(node, update)
    m.size += len(key)
}
```

**The critical detail**: even if the key doesn't exist in the MemTable, we insert a tombstone. Why? Because the key might exist in an SSTable. Without the tombstone, a `Get` would miss in the MemTable and find the old value in the SSTable. The tombstone blocks that.

This is where we diverge from the book's `SortedArray.Del()`, which only deletes entries that exist:

```go
// Book: only deletes if key is found in the array
func (arr *SortedArray) Del(key []byte) (deleted bool, err error) {
    if idx, ok := slices.BinarySearchFunc(arr.keys, key, bytes.Compare); ok {
        arr.keys = slices.Delete(arr.keys, idx, idx+1)  // physically removes it
        return true, nil
    }
    return false, nil
}
```

### Get: Three-Way Return

```go
func (m *MemTable) Get(key []byte) (value []byte, found bool, tombstone bool) {
    _, node := m.findPath(key)
    if node == nil {
        return nil, false, false // key not in this MemTable
    }
    if node.tombstone {
        return nil, true, true // key was explicitly deleted
    }
    return node.value, true, false // key found with value
}
```

**Why three return values?** Because the caller needs to distinguish three cases:

| `found` | `tombstone` | Meaning |
|---------|-------------|---------|
| `false` | `false` | Key not in this MemTable — check SSTables |
| `true` | `true` | Key was deleted — do NOT check SSTables |
| `true` | `false` | Key found — return the value |

The `BasicKV` engine (Post 06) uses this to decide whether to return `ErrKeyNotFound` or fall through to SSTable lookups (in the full LSM engine, Phase B).

### Size Tracking

```go
func (m *MemTable) Size() int { return m.size }
func (m *MemTable) Len() int  { return m.length }
```

`Size()` returns an approximate byte count — we track it incrementally on every `Put` and `Delete`. It doesn't need to be exact; it's used to decide when the MemTable is "full" and should be flushed to an SSTable. The threshold is typically ~4MB.

### The Iterator

The MemTable iterator is a thin wrapper over level-0 traversal in the skip list:

```go
type MemTableIterator struct {
    curr *memNode
    mem  *MemTable
}

func (m *MemTable) NewIterator() *MemTableIterator {
    return &MemTableIterator{mem: m}
}

func (it *MemTableIterator) Seek(key []byte) bool {
    it.curr = it.mem.seekNode(key)
    return it.Valid()
}

func (it *MemTableIterator) Next() bool {
    if it.curr != nil {
        it.curr = it.curr.levels[0].forward
    }
    return it.Valid()
}

func (it *MemTableIterator) Prev() bool {
    if it.curr != nil {
        it.curr = it.curr.backward
    }
    return it.Valid()
}

func (it *MemTableIterator) Valid() bool {
    return it.curr != nil
}

func (it *MemTableIterator) Key() []byte       { return it.curr.key }
func (it *MemTableIterator) Value() []byte      { return it.curr.value }
func (it *MemTableIterator) IsTombstone() bool   { return it.curr.tombstone }
func (it *MemTableIterator) Close()              {} // no resources to release
```

**Key design choice: the iterator includes tombstones.** When you iterate a MemTable, you see every entry — including tombstones. This is essential for the merge iterator (Phase B), which needs to see tombstones to correctly shadow older values in SSTables.

For end-user iteration (where tombstones should be hidden), the `BasicKV` wraps this in a `noTombstoneIterator` that skips entries where `IsTombstone()` is true.

### The Freeze Pattern

```go
func (m *MemTable) Freeze() {
    m.frozen = true
}
```

When a MemTable reaches its size threshold, we don't immediately flush it to disk (that could take hundreds of milliseconds). Instead, we **freeze** it — mark it as immutable, create a new active MemTable, and flush the frozen one in the background.

```
Before freeze:
  Active MemTable (writes go here)
  WAL paired with active MemTable

After freeze:
  Active MemTable (NEW — empty, writes go here)
  New WAL paired with new MemTable
  Frozen MemTable (immutable, being flushed to SSTable)
  Old WAL (will be deleted after flush completes)
```

The `frozen` flag is checked on `Put` and `Delete` — calling either on a frozen MemTable panics (programmer error, not a runtime condition). This is a safety net during development.

In the full LSM engine (Phase B), the frozen MemTable is still readable — the read path checks the active MemTable first, then all frozen MemTables, then SSTables. This means writes continue uninterrupted while flushing happens in the background.

For the `BasicKV` in Phase A, we don't use `Freeze` yet — there's no background flushing. We include it now so the interface is ready for Phase B.

---

## The Implementation Journey

### Tests We Wrote First

```go
func TestMemTablePutAndGet(t *testing.T) {
    m := NewMemTable()
    m.Put([]byte("alice"), []byte("wonderland"))
    m.Put([]byte("bob"), []byte("builder"))

    val, found, tomb := m.Get([]byte("alice"))
    assert.True(t, found)
    assert.False(t, tomb)
    assert.Equal(t, []byte("wonderland"), val)
}

func TestMemTableOverwrite(t *testing.T) {
    m := NewMemTable()
    m.Put([]byte("key"), []byte("v1"))
    m.Put([]byte("key"), []byte("v2"))

    val, found, _ := m.Get([]byte("key"))
    assert.True(t, found)
    assert.Equal(t, []byte("v2"), val) // latest value wins
}

func TestMemTableDeleteCreatesTombstone(t *testing.T) {
    m := NewMemTable()
    m.Put([]byte("key"), []byte("value"))
    m.Delete([]byte("key"))

    val, found, tomb := m.Get([]byte("key"))
    assert.Nil(t, val)
    assert.True(t, found)  // key IS in the MemTable
    assert.True(t, tomb)   // but it's a tombstone
}

func TestMemTableDeleteNonExistent(t *testing.T) {
    m := NewMemTable()
    m.Delete([]byte("ghost"))

    _, found, tomb := m.Get([]byte("ghost"))
    assert.True(t, found)  // tombstone was inserted
    assert.True(t, tomb)
}

func TestMemTableIteratorSorted(t *testing.T) {
    m := NewMemTable()
    m.Put([]byte("delta"), []byte("4"))
    m.Put([]byte("alpha"), []byte("1"))
    m.Put([]byte("charlie"), []byte("3"))
    m.Put([]byte("bravo"), []byte("2"))

    it := m.NewIterator()
    it.Seek([]byte(""))  // seek to beginning

    keys := []string{}
    for it.Valid() {
        keys = append(keys, string(it.Key()))
        it.Next()
    }
    assert.Equal(t, []string{"alpha", "bravo", "charlie", "delta"}, keys)
}

func TestMemTableIteratorIncludesTombstones(t *testing.T) {
    m := NewMemTable()
    m.Put([]byte("a"), []byte("1"))
    m.Put([]byte("b"), []byte("2"))
    m.Put([]byte("c"), []byte("3"))
    m.Delete([]byte("b"))

    it := m.NewIterator()
    it.Seek([]byte(""))

    // "b" is still visible as a tombstone
    assert.True(t, it.Valid())
    assert.Equal(t, "a", string(it.Key()))
    it.Next()
    assert.Equal(t, "b", string(it.Key()))
    assert.True(t, it.IsTombstone()) // tombstone!
    it.Next()
    assert.Equal(t, "c", string(it.Key()))
}
```

### A Gotcha: Size Tracking on Overwrite

Our first size tracking was wrong — we added `len(key) + len(value)` on every `Put`, even when overwriting an existing key. This meant `Size()` grew without bound even if you repeatedly overwrote the same key.

The fix: on overwrite, subtract the old value size before adding the new one:

```go
if found {
    m.size -= len(old.value) // subtract old
    m.size += len(value)     // add new
    // don't add len(key) again — key was already counted
}
```

### A Gotcha: `Seek("")` Behavior

What should `Seek([]byte(""))` do? It should position the iterator at the first key in the MemTable — because `""` is less than or equal to every possible key in lexicographic order. In a skip list, that means the top-down search should finish at the first real node on level 0, not the head sentinel.

### Why Skip List Fits the MemTable Well

The key benefit is not just asymptotic complexity. The real benefit is structural: the MemTable stays ordered under mutation, supports efficient seek, and exposes a natural forward iterator over the newest mutable layer of the LSM tree. That is exactly what we need for flushes, scans, and later merge logic.

---

## Comparing with the Book

| Aspect | Book's `SortedArray` (0603) | DucklingDB's `MemTable` |
|--------|----------------------------|-------------------------|
| **Storage** | Parallel slices: `keys [][]byte`, `vals [][]byte` | Skip-list nodes with forward towers |
| **Delete** | Physically removes the entry from the slice | Writes a tombstone (never removes) |
| **Lookup** | Binary search in slices | Top-down skip-list traversal |
| **Size tracking** | `Size()` returns `len(keys)` (entry count) | `Size()` returns approximate byte count |
| **Iterator tombstones** | `Deleted()` method added on the iterator | `IsTombstone()` — part of the `Iterator` interface |
| **Freeze** | Not present | `Freeze()` marks immutable for flush |
| **Get return** | `(val, ok, err)` | `(value, found, tombstone)` — three-way |

The biggest difference is the delete behavior. The book's design works for a single-level store where the `SortedArray` is the only data source. Our design works for a multi-level LSM where tombstones must shadow older values in SSTables below.

---

## Trade-offs & What We'd Do Differently

### What We Simplified

**No lock-free skip list.** Our MemTable may be skip-list-backed, but that does not mean it immediately has Pebble-style lock-free reads. The `BasicKV` engine (Post 06) still wraps it with a `sync.RWMutex`. The point is to choose the right structural data structure first; advanced concurrency can come later.

**No memory budget enforcement.** `Size()` tracks an approximate byte count, but `Put` doesn't check it. The caller (the engine) is responsible for checking `Size() >= threshold` and triggering a flush. A production MemTable might reject writes when full, applying backpressure.

**No range deletion support.** RocksDB supports `DeleteRange(start, end)` — a single operation that deletes all keys in a range. This requires a "range tombstone" that covers a key span, not just a single key. We don't implement this (it's significantly more complex).

### What We'd Do Differently Later

Pebble's skip list (`arenaskl`) is worth studying for the next generation of this implementation:
- Fixed-size arena (contiguous byte slice) for all allocations
- Lock-free reads using atomic operations
- Single-writer design (writes still hold a mutex)
- No garbage collection pressure — the arena is freed all at once when the MemTable is discarded after flush

The current version is the educational shape of a skip-list MemTable, not the fully optimized production one.

---

## What's Next

We now have the two core components of a durable key-value store: the WAL (durability) and the MemTable (fast sorted access). In the [next post](06-basic-kv.md), we wire them together into the **BasicKV engine** — a complete implementation of the `Engine` interface that supports Put, Get, Delete, batch writes, and crash recovery.

It won't have SSTables or compaction — everything lives in memory. But it will be correct, durable, and a solid foundation for the full LSM Tree in Phase B.

---

## Further Reading

- [Skip List (Wikipedia)](https://en.wikipedia.org/wiki/Skip_list) — the probabilistic data structure used by LevelDB/RocksDB/Pebble
- [Pebble's `arenaskl` package](https://github.com/cockroachdb/pebble/tree/master/internal/arenaskl) — arena-based skip list with lock-free reads
- [Skip List (Wikipedia)](https://en.wikipedia.org/wiki/Skip_list) — background on probabilistic balancing and search
- [LSM-Based Storage Techniques: A Survey](https://arxiv.org/abs/1812.07527) — Section 3 covers MemTable design choices in depth
