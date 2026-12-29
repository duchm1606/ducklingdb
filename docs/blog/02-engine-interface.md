# Designing the Storage Engine Contract

*Why we wrote zero implementation code before defining three interfaces — and how that one decision saved us from the book's biggest architectural mistake.*

> **DucklingDB Blog Series — Phase A: KV Fundamentals**
> [01: 9 Design Decisions](01-storage-foundation-design.md) | **02: Engine Interface** | [03: Entry Encoding](03-entry-encoding.md) | [04: Write-Ahead Log](04-write-ahead-log.md) | [05: MemTable](05-memtable.md) | [06: Basic KV](06-basic-kv.md)

---

In the [last post](01-storage-foundation-design.md), we made 9 design decisions that shape DucklingDB's storage foundation — LSM Tree, skip-list MemTable, per-write fsync, and so on. Those decisions tell us *what* to build. This post is about the *contract* — the interface that everything above the storage engine depends on.

If you look at CockroachDB's codebase, the MVCC layer doesn't know it's talking to Pebble. The transaction layer doesn't know it's talking to MVCC. Each layer talks to an interface, not a concrete type. This is what makes the system testable, swappable, and comprehensible.

We're going to steal that idea before writing a single line of implementation code.

---

## The Problem

The reference book we're studying — *"How to Code a Database in 45 Steps with Go"* — takes a different approach. It builds a concrete `KV` struct from the start:

```go
// The book's approach (step 0103)
type KV struct {
    log Log
    mem map[string][]byte
}

func (kv *KV) Set(key []byte, val []byte) (updated bool, err error) { ... }
func (kv *KV) Get(key []byte) (val []byte, ok bool, err error) { ... }
func (kv *KV) Del(key []byte) (deleted bool, err error) { ... }
```

This works fine for the book's scope — a single-node, tutorial-sized database. But it creates a problem for DucklingDB: **every upper layer must know about the concrete type.**

Imagine we've built MVCC on top of `KV`. Now we want to add SSTables and compaction (turning `KV` into a full LSM engine). Every function signature that references `*KV` needs to change. Every test that creates a `*KV` needs updating. The ripple effect is proportional to the size of the codebase above.

Worse: how do we test MVCC in isolation? We'd need a real `KV` with a real WAL and real disk I/O for every MVCC unit test. That's slow and fragile.

The fix is the oldest trick in software engineering: **depend on abstractions, not concretions.**

---

## How Real Databases Do It

### CockroachDB / Pebble

CockroachDB defines an `Engine` interface in its `storage` package. The MVCC layer, transaction layer, and Raft storage all depend on this interface:

```go
// Simplified from CockroachDB's storage.Engine
type Engine interface {
    Close()
    NewBatch() Batch
    NewIterator(IterOptions) Iterator
    // ... dozens more methods
}
```

Pebble (the concrete LSM engine) implements this interface. But during testing, CockroachDB also has in-memory engine implementations. This means MVCC tests run in milliseconds, not seconds.

### SQLite

SQLite takes the opposite approach — it's a single monolithic C file with no internal abstraction layers. The B-Tree code, pager, and SQL engine are all tightly coupled. This is a deliberate choice: SQLite optimizes for deployment simplicity (one file, zero dependencies) at the cost of modularity.

For an educational project where we want to understand each layer independently, the CockroachDB approach is better.

### LevelDB / RocksDB

LevelDB defines a `DB` interface with `Get`, `Put`, `Delete`, `Write` (batch), and `NewIterator`. RocksDB extends it with hundreds of options. The core contract, though, is remarkably similar to what we're about to define.

---

## Our Design

### The Layered Architecture

Before showing the interfaces, let's see where they fit:

```
    ┌──────────────────────────────────┐
    │   Transactions (M2)              │
    │   - Begin, Commit, Abort         │
    │   - Conflict resolution          │
    ├──────────────────────────────────┤
    │   MVCC Layer (M1 Phase C)        │
    │   - MVCCGet, MVCCPut, MVCCScan   │
    │   - Write intents                │
    ├──────────────────────────────────┤
    │   storage.Engine interface        │  ← you are here
    ├──────────────────────────────────┤
    │   ┌──────────┐  ┌─────────────┐ │
    │   │ BasicKV   │  │ LSMEngine   │ │
    │   │ (Phase A) │  │ (Phase B)   │ │
    │   └──────────┘  └─────────────┘ │
    └──────────────────────────────────┘
```

The `Engine` interface is the **load-bearing abstraction**. Everything above it — MVCC, transactions, Raft — talks through this contract. Everything below it — `BasicKV` (WAL + MemTable), `LSMEngine` (full LSM Tree) — implements it.

### The Engine Interface

This lives in `internal/storage/engine.go`:

```go
package storage

import "errors"

// ErrKeyNotFound is returned by Get when the requested key does not exist.
var ErrKeyNotFound = errors.New("key not found")

// ErrClosed is returned when operating on a closed engine.
var ErrClosed = errors.New("engine is closed")

// Engine is the contract for a sorted key-value storage backend.
// Keys and values are arbitrary byte slices. Keys are stored in
// sorted (lexicographic) order.
//
// All Engine implementations must be safe for concurrent use by
// multiple goroutines.
type Engine interface {
    // Put stores a key-value pair. If the key already exists,
    // its value is overwritten.
    Put(key, value []byte) error

    // Get retrieves the value for a key.
    // Returns (nil, ErrKeyNotFound) if the key does not exist.
    Get(key []byte) ([]byte, error)

    // Delete removes a key. It is not an error to delete a key
    // that doesn't exist.
    Delete(key []byte) error

    // NewIterator returns an iterator over the entire key space.
    // The caller must call Close() when done.
    NewIterator() (Iterator, error)

    // NewBatch creates a write batch for atomic multi-operation writes.
    NewBatch() Batch

    // Close releases all resources held by the engine.
    Close() error
}
```

### The Iterator Interface

The iterator is the workhorse of an LSM Tree. Every range scan, every MVCC version lookup, every compaction merge — they all go through an iterator. The critical method is `Seek`:

```go
// Iterator provides ordered iteration over key-value pairs.
// An iterator must be positioned (via Seek) before reading keys/values.
//
// Iterators are NOT safe for concurrent use.
type Iterator interface {
    // Seek positions the iterator at the first key >= the given key.
    // Returns true if the iterator is pointing at a valid entry.
    Seek(key []byte) bool

    // Next advances to the next key. Returns true if the iterator
    // is still pointing at a valid entry.
    Next() bool

    // Prev moves to the previous key. Returns true if valid.
    Prev() bool

    // Valid returns true if the iterator is positioned at a valid entry.
    Valid() bool

    // Key returns the current key. Only valid when Valid() is true.
    Key() []byte

    // Value returns the current value. Only valid when Valid() is true.
    Value() []byte

    // IsTombstone returns true if the current entry is a deletion marker.
    // Upper layers (like the merge iterator) use this to handle deleted keys.
    IsTombstone() bool

    // Close releases resources held by the iterator.
    Close()
}
```

**Why `IsTombstone()` is on the interface:** In an LSM Tree, deletes don't remove data — they write a tombstone marker. The merge iterator needs to see tombstones so it can prevent deleted keys from "leaking through" from lower SSTables. If we hid tombstones inside the engine, the merge iterator couldn't work correctly.

This is a design choice the book doesn't make. The book's `SortedArray` (step 0603) has a `Deleted()` method on its iterator, but it's not part of any shared interface — it's a concrete method on a concrete type. We promote it to the interface because every sorted data structure in the LSM Tree (MemTable, SSTable, merge result) needs to expose tombstone information.

### The Batch Interface

```go
// Batch groups multiple writes into a single atomic operation.
// Either all operations in the batch are applied, or none are.
//
// Batches are NOT safe for concurrent use.
type Batch interface {
    // Put adds a put operation to the batch.
    Put(key, value []byte)

    // Delete adds a delete operation to the batch.
    Delete(key []byte)

    // Commit atomically applies all operations in the batch.
    // After Commit, the batch should not be reused.
    Commit() error

    // Reset clears the batch for reuse.
    Reset()
}
```

**Why `Batch` exists:** As we discussed in [Post 01's WAL decision](01-storage-foundation-design.md#3-wal-per-write-fsync-vs-batched-fsync), `fsync` costs ~1ms per call. A batch of 100 writes with one `fsync` is 100x faster than 100 individual writes. But beyond performance, batches provide **atomicity** — either all operations in the batch succeed, or none do. This is how transactions commit their writes.

### Sentinel Errors

We define two sentinel errors:

```go
var ErrKeyNotFound = errors.New("key not found")
var ErrClosed      = errors.New("engine is closed")
```

**Why sentinel errors instead of booleans?** The book's `Get` returns `(val []byte, ok bool, err error)` — a three-return-value signature. This works, but it's awkward for callers:

```go
// The book's approach — three return values
val, ok, err := kv.Get(key)
if err != nil { return err }
if !ok { /* handle missing key */ }

// Our approach — sentinel error
val, err := engine.Get(key)
if errors.Is(err, storage.ErrKeyNotFound) { /* handle missing key */ }
if err != nil { return err }
```

Sentinel errors compose better with Go's error handling idioms. They're also more extensible — when MVCC adds `ErrWriteIntentFound`, it fits naturally into the same pattern.

---

## The Implementation Journey

### What We Wrote First

Literally just the interface file. No tests (there's nothing to test), no implementation. Just three interfaces, two errors, and a lot of doc comments.

```
internal/
└── storage/
    └── engine.go    ← this is the entire output of step A.1
```

The verification step was: `go build ./internal/storage/...` compiles, and the interfaces are importable from other packages.

### Design Decisions Along the Way

**Decision 1: `NewIterator() (Iterator, error)` vs `NewIterator() Iterator`**

We debated whether `NewIterator` should return an error. The argument against: "what could go wrong creating an iterator?" The argument for: in the full LSM engine, creating an iterator might need to acquire a snapshot, open file handles, or lock the current SSTable set. Any of those could fail.

We went with `(Iterator, error)` to be safe. Implementations that can't fail just return `nil` for the error.

**Decision 2: `IsTombstone()` on the Iterator**

This was the most contentious choice. An alternative design puts tombstone handling entirely inside the engine — the external iterator never sees them. This is cleaner for external callers but makes the merge iterator impossible to implement as a generic combiner.

We chose to expose tombstones because the merge iterator is the most performance-critical component in the LSM Tree, and it needs raw access to the sorted data including tombstones.

**Decision 3: `Get` returns `error` for missing keys**

Some databases (BoltDB, badger) return `nil` for missing keys instead of an error. We chose `ErrKeyNotFound` because `nil` is also a valid value — `Put(key, nil)` is legal and means "this key exists with an empty value." Returning `nil` from `Get` would be ambiguous: does it mean "key doesn't exist" or "key exists with nil value"?

### The Compile-Time Interface Check Pattern

Here's a Go idiom we'll use throughout the project:

```go
// In basic_kv.go (or any implementation file)
var _ storage.Engine = (*BasicKV)(nil)
```

This line does nothing at runtime. But if `BasicKV` doesn't implement every method of `storage.Engine`, the code won't compile. It's a free correctness check — much better than discovering the mismatch when you try to pass a `*BasicKV` to a function expecting `Engine`.

We'll add this line to every `Engine` implementation: `BasicKV`, `LSMEngine`, and any test doubles.

---

## How This Differs from the Book

| Aspect | Book (step 0103) | DucklingDB |
|--------|-------------------|------------|
| **Abstraction** | Concrete `KV` struct — all callers depend on it | `Engine` interface — callers depend on the contract |
| **Data structure** | `map[string][]byte` (unsorted hash map) | Sorted MemTable (skip list) behind the interface |
| **Get signature** | `Get(key) (val, ok, err)` — three returns | `Get(key) (val, err)` — sentinel error for missing |
| **Delete behavior** | `Del` returns `(deleted bool, err)` — only deletes if key exists | `Delete` always succeeds — writes a tombstone even for absent keys |
| **Iterator** | Added later in step 0402 as a concrete type | Part of the `Engine` interface from day one |
| **Batch** | Not in the early steps | Part of the `Engine` interface from day one |
| **Tombstones** | Book deletes from the map — no tombstone concept until SSTables | Tombstones from the start — consistent with LSM semantics |

The biggest difference is the **delete behavior**. The book's `KV.Del()` checks if the key exists in the map and only writes a WAL entry if it does:

```go
// Book's approach
func (kv *KV) Del(key []byte) (deleted bool, err error) {
    _, deleted = kv.mem[string(key)]
    if deleted {
        // only write to WAL if key was in memory
        err = kv.log.Write(&Entry{key: key, deleted: true})
        delete(kv.mem, string(key))
    }
    return
}
```

This is correct for a hash-map-based store, but it breaks in an LSM Tree. Why? Because the key might exist in an SSTable that we haven't checked. If we skip the tombstone, a future read would "fall through" the MemTable and find the old value in the SSTable. Our `Delete` always writes a tombstone — it's the only safe choice.

---

## Trade-offs & What We'd Do Differently

### What We Simplified

**No `IterOptions`**. CockroachDB's `Engine.NewIterator` takes an `IterOptions` struct with lower/upper bounds, key types filter, and prefix iteration mode. We return an unbounded iterator. Bounded iteration can be added as a wrapper or as an `IterOptions` parameter later without changing the interface.

**No `MVCCIterator` distinction**. CockroachDB has separate `Iterator` and `MVCCIterator` interfaces — the MVCC iterator understands timestamp encoding and can skip to the next key prefix efficiently. We'll add this distinction in Phase C if needed.

**No `ReadWriter` separation**. CockroachDB splits the engine into `Reader` (read-only snapshot) and `Writer` (mutable). This enables true snapshot isolation at the engine level. Our `Engine` interface combines both. Splitting it later is a backward-compatible change (add `Reader` and `Writer` interfaces, have `Engine` embed both).

### What a Production Database Would Do

A production `Engine` interface would include:

- **`NewSnapshot() Snapshot`** — a point-in-time consistent read view
- **`IngestSSTable(path string) error`** — for bulk loading and Raft snapshot application
- **`GetMetrics() Metrics`** — compaction stats, cache hit rates, disk usage
- **`Compact(start, end []byte) error`** — trigger manual compaction of a key range
- **`Flush() error`** — force MemTable flush (used before backup or snapshot)

Each of these can be added to our interface when we need it. The beauty of Go interfaces is that adding methods doesn't break existing implementations (at compile time, yes — but we control all implementations).

---

## What's Next

We have a contract. Now we need to build the first piece that goes *into* an engine implementation: the atomic unit of data that flows through the WAL, gets stored in the MemTable, and eventually lands in an SSTable.

In the [next post](03-entry-encoding.md), we build the **Entry encoder** — hand-rolled binary serialization with CRC32 checksums. It's the "atoms of a database" — the smallest unit of durability.

---

## Further Reading

- [CockroachDB's `storage.Engine` interface](https://github.com/cockroachdb/cockroach/blob/master/pkg/storage/engine.go) — the full interface with ~50 methods
- [Pebble's `DB` interface](https://github.com/cockroachdb/pebble) — the LSM engine that implements it
- [Go interface design best practices](https://go.dev/wiki/CodeReviewComments#interfaces) — "accept interfaces, return structs"
- *Effective Go* — [Interfaces and types](https://go.dev/doc/effective_go#interfaces)
