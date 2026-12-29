# Wiring It All Together: The BasicKV Engine

*The WAL gives us durability. The MemTable gives us fast sorted access. Put them together and you have a key-value store that survives crashes, supports batch writes, and implements the Engine interface in under 200 lines of Go.*

> **DucklingDB Blog Series — Phase A: KV Fundamentals**
> [01: 9 Design Decisions](01-storage-foundation-design.md) | [02: Engine Interface](02-engine-interface.md) | [03: Entry Encoding](03-entry-encoding.md) | [04: Write-Ahead Log](04-write-ahead-log.md) | [05: MemTable](05-memtable.md) | **06: Basic KV**

---

In the [last four posts](02-engine-interface.md), we built the pieces: an interface contract ([Post 02](02-engine-interface.md)), binary entry encoding ([Post 03](03-entry-encoding.md)), a durable WAL ([Post 04](04-write-ahead-log.md)), and a skip-list-backed sorted MemTable ([Post 05](05-memtable.md)). Now we compose them into a working key-value engine.

This post is about the composition pattern — how two simple components (WAL + MemTable) combine into something greater than the sum of their parts. The result is a fully durable, concurrent-safe key-value store that passes every test in the `Engine` contract.

It's also deliberately limited: everything lives in memory, there are no SSTables, no compaction, no levels. That's Phase B. The point of `BasicKV` is to prove that the foundation is solid before we build on top of it.

---

## The Problem

We have two components that each solve half the problem:


| Component    | Strength                        | Weakness                                 |
| ------------ | ------------------------------- | ---------------------------------------- |
| **WAL**      | Durable (survives crashes)      | No random access — sequential reads only |
| **MemTable** | Fast lookups + sorted iteration | Volatile (lost on crash)                 |


The WAL can tell us what happened, but it can't answer "what's the current value of key X?" The MemTable can answer that question instantly, but it forgets everything on crash.

Together:

- **Writes** go to the WAL first (durability), then the MemTable (fast access)
- **Reads** go to the MemTable only (everything that's in the WAL is also in the MemTable)
- **Recovery** replays the WAL into a fresh MemTable

This is the same pattern CockroachDB/Pebble uses, just without the SSTable and compaction layers.

---

## How Real Databases Do It

### The Book's KV (Step 0105)

The book's `KV` is remarkably similar to what we're building:

```go
// Book's KV (0105/kv.go)
type KV struct {
    log Log
    mem map[string][]byte
}

func (kv *KV) Open() error {
    kv.log.Open()
    kv.mem = map[string][]byte{}
    // replay log into mem
    for {
        ent := Entry{}
        eof, err := kv.log.Read(&ent)
        if eof { break }
        if ent.deleted {
            delete(kv.mem, string(ent.key))
        } else {
            kv.mem[string(ent.key)] = ent.val
        }
    }
    return nil
}
```

Three differences from our approach:

1. **Hash map vs. ordered MemTable** — the book uses `map[string][]byte`, we use a skip-list-backed MemTable
2. **No interface** — the book's `KV` is a concrete type, not an interface implementation
3. **No concurrency** — the book's `KV` has no mutex; our `BasicKV` uses `sync.RWMutex`

### CockroachDB's Engine Layer

In CockroachDB, the composition is more complex:

```
Pebble Engine
├── Active MemTable + WAL
├── Immutable MemTable queue (being flushed)
├── L0 SSTables (overlapping)
├── L1-L6 SSTables (non-overlapping)
└── Compaction scheduler
```

The `BasicKV` is the first row of this stack. The full `LSMEngine` (Phase B) will add the rest.

---

## Our Design

### The Struct

```go
package lsm

import (
    "sync"

    "github.com/duchm1606/ducklingdb/internal/storage"
)

// Compile-time interface check
var _ storage.Engine = (*BasicKV)(nil)

type BasicKV struct {
    mu  sync.RWMutex
    dir string
    wal *WAL
    mem *MemTable
}
```

That compile-time interface check on line 3 is a pattern we introduced in [Post 02](02-engine-interface.md#the-compile-time-interface-check-pattern):

```go
var _ storage.Engine = (*BasicKV)(nil)
```

If `BasicKV` is missing any method from `storage.Engine`, this line fails to compile. It costs nothing at runtime and catches interface mismatches immediately. We add this to every `Engine` implementation.

### The Write Path

```
Put(key, value)
     │
     ▼
  mu.Lock()            ← exclusive write lock
     │
     ▼
  WAL.Append(Entry{    ← durable write (includes fsync)
    Key: key,
    Value: value,
    Op: OpPut,
  })
     │
     ▼
  MemTable.Put(key,    ← in-memory update
    value)
     │
     ▼
  mu.Unlock()
     │
     ▼
  return nil
```

```go
func (kv *BasicKV) Put(key, value []byte) error {
    kv.mu.Lock()
    defer kv.mu.Unlock()

    // WAL first — if this fails, we don't update the MemTable
    err := kv.wal.Append(&Entry{Key: key, Value: value, Op: OpPut})
    if err != nil {
        return fmt.Errorf("WAL append: %w", err)
    }

    // MemTable second — this cannot fail (in-memory operation)
    kv.mem.Put(key, value)
    return nil
}

func (kv *BasicKV) Delete(key []byte) error {
    kv.mu.Lock()
    defer kv.mu.Unlock()

    err := kv.wal.Append(&Entry{Key: key, Op: OpDelete})
    if err != nil {
        return fmt.Errorf("WAL append: %w", err)
    }

    kv.mem.Delete(key)
    return nil
}
```

**The cardinal rule: WAL first, MemTable second.** If `WAL.Append` returns an error, we do NOT update the MemTable. This ensures the MemTable is always a subset of (or equal to) the WAL. On recovery, replaying the WAL reconstructs the MemTable exactly.

What if the MemTable update panics? It shouldn't — `Put` and `Delete` are pure in-memory operations with no error paths. But even if it did, the WAL has the entry. On restart, the replay would apply it. This is the beauty of WAL-first: the WAL is the source of truth, and the MemTable is a derived cache.

### The Read Path

```
Get(key)
     │
     ▼
  mu.RLock()           ← shared read lock (multiple readers OK)
     │
     ▼
  MemTable.Get(key)
     │
     ├── found, not tombstone → return value
     ├── found, tombstone → return ErrKeyNotFound
     └── not found → return ErrKeyNotFound
     │
     ▼
  mu.RUnlock()
```

```go
func (kv *BasicKV) Get(key []byte) ([]byte, error) {
    kv.mu.RLock()
    defer kv.mu.RUnlock()

    value, found, tombstone := kv.mem.Get(key)
    if !found || tombstone {
        return nil, storage.ErrKeyNotFound
    }
    return value, nil
}
```

In `BasicKV`, everything is in memory. There are no SSTables to check. The MemTable is the only data source. In the full `LSMEngine` (Phase B), a miss in the MemTable would fall through to SSTable lookups:

```go
// Future LSMEngine.Get (Phase B) — not implemented yet
func (e *LSMEngine) Get(key []byte) ([]byte, error) {
    // 1. Check active MemTable
    // 2. Check frozen MemTables (newest first)
    // 3. Check L0 SSTables (all of them — they overlap)
    // 4. Check L1+ SSTables (one per level — binary search on ranges)
    // First source to return a result (value or tombstone) wins
}
```

### WAL Replay on Startup

```go
func OpenBasicKV(dir string) (*BasicKV, error) {
    // Ensure the directory exists
    if err := os.MkdirAll(dir, 0755); err != nil {
        return nil, fmt.Errorf("create dir: %w", err)
    }

    // Open (or create) the WAL
    walPath := filepath.Join(dir, "wal")
    wal, err := OpenWAL(walPath)
    if err != nil {
        return nil, fmt.Errorf("open WAL: %w", err)
    }

    // Replay the WAL into a fresh MemTable
    entries, err := wal.ReadAll()
    if err != nil {
        wal.Close()
        return nil, fmt.Errorf("read WAL: %w", err)
    }

    mem := NewMemTable()
    for _, e := range entries {
        switch e.Op {
        case OpPut:
            mem.Put(e.Key, e.Value)
        case OpDelete:
            mem.Delete(e.Key)
        }
    }

    return &BasicKV{dir: dir, wal: wal, mem: mem}, nil
}
```

The replay is straightforward: read every entry from the WAL, apply it to the MemTable. Puts become `Put`, deletes become `Delete` (which inserts a tombstone). After replay, the MemTable is identical to what it was before the crash.

**What about partial entries?** `WAL.ReadAll()` handles this (as we described in [Post 04](04-write-ahead-log.md#crash-recovery-trust-then-verify)). It returns all good entries and silently discards any partial or corrupted entries at the tail. We might lose the last in-flight write, but everything before it is safe.

### Concurrency with sync.RWMutex

We use `sync.RWMutex` because the read/write patterns are asymmetric:


| Lock type      | Who holds it                    | Who can also hold it                |
| -------------- | ------------------------------- | ----------------------------------- |
| `RLock` (read) | `Get`, `NewIterator`            | Other readers (concurrent reads OK) |
| `Lock` (write) | `Put`, `Delete`, `Batch.Commit` | Nobody (exclusive)                  |


This means:

- Multiple goroutines can call `Get` simultaneously without blocking each other
- A `Put` blocks all `Get` calls until it completes (and vice versa)
- Two `Put` calls are serialized (one waits for the other)

For `BasicKV`, this is sufficient. The bottleneck is `fsync` (~1ms), not the mutex. A fancier concurrency model (lock-free MemTable reads) would save microseconds while `fsync` costs milliseconds.

### Batch Writes

The `Batch` interface (from [Post 02](02-engine-interface.md)) amortizes the fsync cost:

```go
type basicBatch struct {
    kv      *BasicKV
    entries []Entry
}

func (kv *BasicKV) NewBatch() storage.Batch {
    return &basicBatch{kv: kv}
}

func (b *basicBatch) Put(key, value []byte) {
    b.entries = append(b.entries, Entry{
        Key: append([]byte{}, key...), // copy — caller might reuse the slice
        Value: append([]byte{}, value...),
        Op: OpPut,
    })
}

func (b *basicBatch) Delete(key []byte) {
    b.entries = append(b.entries, Entry{
        Key: append([]byte{}, key...),
        Op: OpDelete,
    })
}

func (b *basicBatch) Commit() error {
    b.kv.mu.Lock()
    defer b.kv.mu.Unlock()

    // Write ALL entries to WAL with a single fsync
    for _, e := range b.entries {
        // Write without fsync (raw write to file)
        if _, err := b.kv.wal.fp.Write(e.Encode()); err != nil {
            return fmt.Errorf("batch WAL write: %w", err)
        }
    }
    // One fsync for the entire batch
    if err := b.kv.wal.fp.Sync(); err != nil {
        return fmt.Errorf("batch WAL sync: %w", err)
    }

    // Apply all entries to MemTable
    for _, e := range b.entries {
        switch e.Op {
        case OpPut:
            b.kv.mem.Put(e.Key, e.Value)
        case OpDelete:
            b.kv.mem.Delete(e.Key)
        }
    }
    return nil
}

func (b *basicBatch) Reset() {
    b.entries = b.entries[:0]
}
```

**Key insight:** A batch of 100 entries does one `fsync` instead of 100. At ~1ms per `fsync`, that's 100x faster:

```
Individual writes (100 entries):
  100 × Write + 100 × Sync = ~100ms

Batch write (100 entries):
  100 × Write + 1 × Sync = ~1.5ms
```

This is exactly why CockroachDB uses batched writes for transaction commits. A transaction that writes to 50 keys commits all 50 in one batch — one WAL write, one fsync.

**Note on atomicity:** The batch is atomic in the WAL — either all entries are written and fsynced, or none are (if we crash mid-write, the partial entries are discarded by crash recovery). The MemTable updates happen after the fsync, so they're always consistent with the WAL.

### The Iterator

The `BasicKV` iterator wraps the MemTable iterator with a tombstone filter:

```go
func (kv *BasicKV) NewIterator() (storage.Iterator, error) {
    kv.mu.RLock()
    inner := kv.mem.NewIterator()
    // Note: we hold RLock for the lifetime of the iterator.
    // The caller must call Close() to release it.
    return &noTombstoneIterator{inner: inner, mu: &kv.mu}, nil
}

type noTombstoneIterator struct {
    inner *MemTableIterator
    mu    *sync.RWMutex
}

func (it *noTombstoneIterator) Seek(key []byte) bool {
    if !it.inner.Seek(key) {
        return false
    }
    // Skip past tombstones
    for it.inner.Valid() && it.inner.IsTombstone() {
        it.inner.Next()
    }
    return it.inner.Valid()
}

func (it *noTombstoneIterator) Next() bool {
    for it.inner.Next() {
        if !it.inner.IsTombstone() {
            return true
        }
    }
    return false
}

func (it *noTombstoneIterator) Key() []byte       { return it.inner.Key() }
func (it *noTombstoneIterator) Value() []byte      { return it.inner.Value() }
func (it *noTombstoneIterator) Valid() bool         { return it.inner.Valid() }
func (it *noTombstoneIterator) IsTombstone() bool   { return false } // never
func (it *noTombstoneIterator) Prev() bool {
    for it.inner.Prev() {
        if !it.inner.IsTombstone() {
            return true
        }
    }
    return false
}

func (it *noTombstoneIterator) Close() {
    it.inner.Close()
    it.mu.RUnlock() // release the read lock
}
```

The iterator holds the `RLock` for its entire lifetime. This prevents writes from modifying the MemTable while the iterator is in use. The caller MUST call `Close()` when done — leaking an iterator deadlocks all writes.

### Close

```go
func (kv *BasicKV) Close() error {
    kv.mu.Lock()
    defer kv.mu.Unlock()
    return kv.wal.Close()
}
```

Simple: close the WAL file handle. The MemTable is garbage collected.

---

## The Implementation Journey

### Tests We Wrote First

```go
func TestBasicKVImplementsEngine(t *testing.T) {
    // Compile-time check — this test exists just to verify the assertion
    var _ storage.Engine = (*BasicKV)(nil)
}

func TestBasicKVPutAndGet(t *testing.T) {
    kv, _ := OpenBasicKV(t.TempDir())
    defer kv.Close()

    require.NoError(t, kv.Put([]byte("name"), []byte("Alice")))

    val, err := kv.Get([]byte("name"))
    require.NoError(t, err)
    assert.Equal(t, []byte("Alice"), val)
}

func TestBasicKVPersistence(t *testing.T) {
    dir := t.TempDir()

    // Write 100 keys, close
    kv1, _ := OpenBasicKV(dir)
    for i := 0; i < 100; i++ {
        kv1.Put(
            []byte(fmt.Sprintf("key-%04d", i)),
            []byte(fmt.Sprintf("val-%04d", i)),
        )
    }
    kv1.Close()

    // Reopen — all 100 keys must be present
    kv2, _ := OpenBasicKV(dir)
    defer kv2.Close()
    for i := 0; i < 100; i++ {
        val, err := kv2.Get([]byte(fmt.Sprintf("key-%04d", i)))
        require.NoError(t, err)
        assert.Equal(t, fmt.Sprintf("val-%04d", i), string(val))
    }
}

func TestBasicKVDeletePersistence(t *testing.T) {
    dir := t.TempDir()

    kv1, _ := OpenBasicKV(dir)
    kv1.Put([]byte("key"), []byte("value"))
    kv1.Delete([]byte("key"))
    kv1.Close()

    // Reopen — key should still be deleted
    kv2, _ := OpenBasicKV(dir)
    defer kv2.Close()
    _, err := kv2.Get([]byte("key"))
    assert.ErrorIs(t, err, storage.ErrKeyNotFound)
}

func TestBasicKVBatch(t *testing.T) {
    kv, _ := OpenBasicKV(t.TempDir())
    defer kv.Close()

    batch := kv.NewBatch()
    batch.Put([]byte("a"), []byte("1"))
    batch.Put([]byte("b"), []byte("2"))
    batch.Put([]byte("c"), []byte("3"))
    batch.Delete([]byte("b"))
    require.NoError(t, batch.Commit())

    // "a" and "c" exist, "b" was deleted
    val, _ := kv.Get([]byte("a"))
    assert.Equal(t, []byte("1"), val)
    _, err := kv.Get([]byte("b"))
    assert.ErrorIs(t, err, storage.ErrKeyNotFound)
    val, _ = kv.Get([]byte("c"))
    assert.Equal(t, []byte("3"), val)
}
```

### A Gotcha: Byte Slice Aliasing in Batches

Our first batch implementation stored the key/value slices directly:

```go
func (b *basicBatch) Put(key, value []byte) {
    b.entries = append(b.entries, Entry{Key: key, Value: value, Op: OpPut})
}
```

Bug: the caller might reuse the `key` and `value` slices between calls. By the time `Commit` runs, all entries might point to the same (overwritten) slice. The fix: copy the slices:

```go
b.entries = append(b.entries, Entry{
    Key:   append([]byte{}, key...),   // defensive copy
    Value: append([]byte{}, value...),
    Op:    OpPut,
})
```

This is a classic Go gotcha: slices are reference types. If you store a slice and the caller mutates the underlying array, your stored slice changes too. Always copy when you don't control the caller's lifecycle.

### A Gotcha: Iterator Locking

Our first iterator implementation didn't hold a lock. This worked in single-threaded tests but was a data race under concurrent use: a writer could modify the MemTable's `entries` slice while the iterator was traversing it.

The fix: the iterator holds `RLock` from creation until `Close()`. This is why `Close()` is mandatory — leaking an iterator blocks all writers forever. We considered alternatives:

1. **Copy the entries slice at iterator creation** — safe but expensive (copies ~4MB of data)
2. **Snapshot the MemTable** — immutable view at creation time — clean but requires COW (copy-on-write) semantics
3. **Hold RLock for the iterator's lifetime** — simple, correct, but the caller must remember to close

We went with option 3 because it's the simplest. The full `LSMEngine` (Phase B) will likely use option 2 (the frozen MemTable pattern from [Post 05](05-memtable.md)).

---

## Comparing with the Book


| Aspect             | Book's `KV` (0105)                     | DucklingDB's `BasicKV`                   |
| ------------------ | -------------------------------------- | ---------------------------------------- |
| **Data structure** | `map[string][]byte` (hash map)         | Sorted `MemTable` (skip list)            |
| **Interface**      | Concrete struct with `Set`/`Get`/`Del` | Implements `storage.Engine`              |
| **Concurrency**    | None                                   | `sync.RWMutex`                           |
| **Batch**          | Not available                          | `NewBatch()` with single-fsync commit    |
| **Iterator**       | Not available (added in step 0402)     | `NewIterator()` with tombstone filtering |
| **Delete**         | Removes from map                       | Writes tombstone to MemTable             |
| **Get signature**  | `(val, ok, err)` — three returns       | `(val, err)` — sentinel error            |


The book's `KV` is ~60 lines. Our `BasicKV` is ~200 lines (including batch, iterator, and concurrency). The extra code buys us interface compliance, concurrency safety, batch writes, and proper tombstone semantics.

---

## Trade-offs & What We'd Do Differently

### Why This Is "Basic"

The name `BasicKV` is intentional. Here's what it can't do:


| Limitation           | Consequence                 | Fixed in Phase B                            |
| -------------------- | --------------------------- | ------------------------------------------- |
| **No SSTables**      | All data must fit in memory | SSTable flush when MemTable is full         |
| **No compaction**    | WAL grows without bound     | WAL deleted after flush; SSTables compacted |
| **No levels**        | Reads only check one source | Merge iterator across MemTable + SSTables   |
| **No bloom filters** | N/A (no SSTables to skip)   | Per-SSTable bloom filters                   |
| **No size limit**    | MemTable grows until OOM    | Flush threshold triggers SSTable write      |


For testing and development, `BasicKV` is perfect. It's fast (everything in memory), correct (WAL ensures durability), and simple (no background goroutines, no file management beyond the WAL). We'll use it for MVCC prototyping before the full LSM engine is ready.

### The MemTable Capacity Problem

Right now, `BasicKV` replays the entire WAL into memory on startup. If you wrote 10GB of data before crashing, the WAL is 10GB, and replay needs 10GB of RAM for the MemTable. That's clearly not sustainable.

In the full `LSMEngine`:

1. When the MemTable reaches ~4MB, it's frozen and flushed to an SSTable
2. The paired WAL is deleted after the flush completes
3. A new MemTable + WAL is created
4. On startup, only the last WAL (since the last flush) needs to be replayed — typically a few MB

`BasicKV` is a stepping stone. It proves the WAL → MemTable pattern works, then Phase B adds the SSTable flush to make it sustainable.

### What a Production Engine Would Add

Beyond SSTables and compaction, a production engine has:

- **Write stall**: When L0 has too many unflushed SSTables, slow down writes to give compaction time to catch up
- **Rate limiting**: Limit compaction I/O to avoid starving foreground reads
- **Compression**: Snappy/Zstd compression per SSTable block
- **Encryption at rest**: Transparent encryption of SSTable files
- **Metrics**: Write amplification, compaction stats, cache hit rates, iterator counts
- **WAL failover**: Switch to a secondary WAL directory if the primary disk fills up

Each of these is a significant feature. DucklingDB will add some of them (compression in Phase B.6, metrics for debugging) and skip others (encryption, failover).

---

## Phase A Complete

With `BasicKV`, Phase A is done. Let's take stock of what we built:

```
Phase A: KV Fundamentals + Write-Ahead Log

  Post 02: Engine Interface    → The contract (Engine, Iterator, Batch)
  Post 03: Entry Encoding     → The atom (binary format + CRC32)
  Post 04: Write-Ahead Log    → Durability (append + fsync + crash recovery)
  Post 05: MemTable           → Fast access (skip list + tombstones)
  Post 06: Basic KV           → Composition (WAL + MemTable = durable KV store)
```

The dependency chain is clean:

```
Entry Encoding (03)
     │
     ▼
Write-Ahead Log (04)
     │                  MemTable (05)
     │                      │
     ▼                      ▼
     └────── BasicKV (06) ──┘
                 │
                 ▼
         Engine Interface (02)
```

Every component is independently testable. The `Entry` tests don't need a WAL. The WAL tests don't need a MemTable. The MemTable tests don't need a WAL. Only `BasicKV` brings them together.

**What we have**: A durable key-value store that survives crashes, supports batch writes, handles concurrent readers, and implements a clean interface that MVCC and transactions can build on.

**What comes next**: Phase B adds SSTables (persistent sorted files), the merge iterator (combining multiple sorted sources), bloom filters (skipping irrelevant SSTables), and level-based compaction (managing disk space). The MemTable will flush to SSTables when it's full, the WAL will rotate, and we'll have a real LSM Tree.

But Phase A is the foundation. Get this wrong, and nothing above works. Get it right — as we believe we have — and everything above is built on solid ground.

---

## Further Reading

- [CockroachDB Architecture: Storage Layer](https://www.cockroachlabs.com/docs/stable/architecture/storage-layer.html) — how our BasicKV maps to the real thing
- [Pebble Design Doc](https://github.com/cockroachdb/pebble/blob/master/docs/rocksdb.md) — the production version of what we're building
- [Go `sync.RWMutex](https://pkg.go.dev/sync#RWMutex)` — the concurrency primitive our engine depends on
- [Designing Data-Intensive Applications, Chapter 3](https://dataintensive.net/) — "Storage and Retrieval" covers LSM Trees and B-Trees in depth

