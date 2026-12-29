# Building a Storage Engine from Scratch

A hands-on tutorial for building DucklingDB's storage foundation — an LSM Tree, MVCC layer, and Hybrid Logical Clock — in Go. By the end, you'll have a durable, multi-versioned key-value store that supports timestamped reads, write intents, and historical queries.

**Prerequisites**: Basic Go knowledge (structs, interfaces, slices, error handling, `testing` package). No database internals experience needed — that's what we're here to learn.

**Reference code**: `db_project+solution/db_solution/` contains the book's completed implementation. Study it when stuck, but write your own code — copying won't teach you anything.

---

## Table of Contents

### Phase A: KV Fundamentals + Write-Ahead Log
- [Chapter 0: Project Setup](#chapter-0-project-setup)
- [Chapter 1: The Engine Interface](#chapter-1-the-engine-interface)
- [Chapter 2: WAL Entry Encoding](#chapter-2-wal-entry-encoding)
- [Chapter 3: Write-Ahead Log](#chapter-3-write-ahead-log)
- [Chapter 4: MemTable](#chapter-4-memtable)
- [Chapter 5: Basic KV Engine](#chapter-5-basic-kv-engine)

### Phase B: SSTable + Multi-Level LSM + Compaction
- [Chapter 6: SSTable — Sorted Files on Disk](#chapter-6-sstable--sorted-files-on-disk)
- [Chapter 7: Merge Iterator](#chapter-7-merge-iterator)
- [Chapter 8: Bloom Filters](#chapter-8-bloom-filters)
- [Chapter 9: Crash-Safe Metadata](#chapter-9-crash-safe-metadata)
- [Chapter 10: Compaction](#chapter-10-compaction)
- [Chapter 11: Full LSM Engine](#chapter-11-full-lsm-engine)

### Phase C: MVCC — Multi-Version Concurrency Control
- [Chapter 12: MVCC Key Encoding](#chapter-12-mvcc-key-encoding)
- [Chapter 13: MVCC Operations](#chapter-13-mvcc-operations)
- [Chapter 14: Write Intents and Resolution](#chapter-14-write-intents-and-resolution)

### Phase D: Hybrid Logical Clock
- [Chapter 15: Hybrid Logical Clock](#chapter-15-hybrid-logical-clock)

---

# Phase A: KV Fundamentals + Write-Ahead Log

We start at the very bottom — how do you store a key-value pair so that it survives a power failure?

---

## Chapter 0: Project Setup

### What you'll do
Initialize the Go module and create the directory structure.

### Steps

```bash
cd /path/to/ducklingdb
go mod init github.com/<your-username>/ducklingdb
mkdir -p internal/storage/lsm
mkdir -p internal/storage/mvcc
mkdir -p internal/util/hlc
```

Your directory tree should look like:

```
ducklingdb/
├── internal/
│   ├── storage/
│   │   ├── lsm/       # LSM Tree (Chapters 2–11)
│   │   └── mvcc/      # MVCC layer (Chapters 12–14)
│   └── util/
│       └── hlc/        # Hybrid Logical Clock (Chapter 15)
├── docs/
├── go.mod
└── README.md
```

Install the test assertion library:

```bash
go get github.com/stretchr/testify
```

### Checkpoint
- [ ] `go build ./...` succeeds (nothing to build yet, but no errors)
- [ ] Directory structure exists

---

## Chapter 1: The Engine Interface

### The concept

Every database has a storage engine at the bottom. In CockroachDB it's Pebble (an LSM Tree). In SQLite it's a B-Tree. In DucklingDB, we'll build our own LSM Tree.

But before writing any implementation, we define the **contract** — the interface that all upper layers depend on. This is critical because:

1. **MVCC** (Chapter 12–14) will wrap the engine to add timestamped versions
2. **Transactions** (Milestone 2) will wrap MVCC to add atomicity
3. **Raft** (Milestone 4) will read/write through the engine

None of these layers should know or care whether the engine is an LSM Tree, a B-Tree, or an in-memory map. They just call `Get`, `Put`, `Delete`, and `Scan`.

```
    Transactions
         │
       MVCC
         │
    Engine interface   ← you are here
         │
    ┌────┴────┐
  LSMEngine  (future: PebbleEngine, TestEngine, ...)
```

### What you'll build

**File**: `internal/storage/engine.go`

Define three interfaces:

```go
// Engine is the contract for a sorted key-value storage backend.
// Keys and values are arbitrary byte slices. Keys are stored in
// sorted (lexicographic) order.
type Engine interface {
    // Put stores a key-value pair. If the key already exists, its value is overwritten.
    Put(key, value []byte) error

    // Get retrieves the value for a key. Returns (nil, ErrKeyNotFound) if the key
    // does not exist.
    Get(key []byte) ([]byte, error)

    // Delete removes a key. It is not an error to delete a key that doesn't exist.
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

**Think about the Iterator interface carefully.** An iterator positions itself at a key and moves forward or backward. The critical method is `Seek(key)` — it positions the iterator at the smallest key **greater than or equal to** the target. This is a ceiling operation, and it's how all range scans work.

```go
// Iterator provides ordered iteration over key-value pairs.
// An iterator must be positioned (via Seek) before reading keys/values.
type Iterator interface {
    // Seek positions the iterator at the first key >= the given key.
    // Returns true if the iterator is pointing at a valid entry.
    Seek(key []byte) bool

    // Next advances to the next key. Returns true if the iterator is
    // still pointing at a valid entry.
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
    // Upper layers (like the merge iterator) use this to skip deleted keys.
    IsTombstone() bool

    // Close releases resources held by the iterator.
    Close()
}
```

**Why `IsTombstone()`?** In an LSM Tree, deletes don't remove data immediately — they write a special "tombstone" marker. The merge iterator needs to see tombstones so it can hide deleted keys from the caller. More on this in Chapter 7.

```go
// Batch groups multiple writes into a single atomic operation.
// Either all operations in the batch are applied, or none are.
type Batch interface {
    // Put adds a put operation to the batch.
    Put(key, value []byte)

    // Delete adds a delete operation to the batch.
    Delete(key []byte)

    // Commit atomically applies all operations in the batch.
    Commit() error

    // Reset clears the batch for reuse.
    Reset()
}
```

Also define the sentinel error:

```go
var ErrKeyNotFound = errors.New("key not found")
```

### Why these specific methods?

| Method | Why it exists |
|--------|--------------|
| `Put` | Every database writes data |
| `Get` | Point lookups — "give me the value for this exact key" |
| `Delete` | Remove data (but in LSM, this writes a tombstone, not an actual removal) |
| `NewIterator` + `Seek` | Range scans — "give me all keys between A and Z". This is how SQL `SELECT ... WHERE key > X` works under the hood. |
| `NewBatch` | Atomic writes — "write these 5 keys together or not at all". WAL entries for a batch are written as one unit. |

### Tests to write

There's nothing to test yet — this is just interfaces. But create a test file that will grow:

**File**: `internal/storage/engine_test.go`

```go
package storage_test

// Tests will be added once we have an implementation.
// Every Engine implementation must pass the same test suite.
```

### Checkpoint
- [ ] `internal/storage/engine.go` compiles
- [ ] All three interfaces are exported: `Engine`, `Iterator`, `Batch`
- [ ] `ErrKeyNotFound` is exported
- [ ] `go build ./internal/storage/...` — no errors

---

## Chapter 2: WAL Entry Encoding

### The concept

Before we can write a WAL (Write-Ahead Log), we need a way to serialize key-value operations into bytes. Every write to the database will be encoded as an `Entry` and appended to a file.

**Why binary encoding?** Because WAL entries are written millions of times. JSON or Protocol Buffers add overhead. A hand-rolled binary format gives us exactly the bytes we need — nothing more.

**Why checksums?** Because disks lie. Power can fail mid-write, leaving a half-written entry. A CRC32 checksum lets us detect corruption and stop replaying at the first bad entry.

### The entry format

Each entry is laid out in memory like this:

```
┌──────────┬──────────┬──────────┬────┬─────────────┬───────────────┐
│ checksum │ key_len  │ val_len  │ op │    key      │     value     │
│ 4 bytes  │ 4 bytes  │ 4 bytes  │ 1  │ key_len     │   val_len     │
│ CRC32    │ uint32   │ uint32   │    │   bytes     │    bytes      │
│ (LE)     │ (LE)     │ (LE)     │    │             │               │
└──────────┴──────────┴──────────┴────┴─────────────┴───────────────┘
 ◄────────── checksum covers everything after itself ──────────────►
```

- **checksum** (4 bytes): CRC32-IEEE of everything that follows (key_len + val_len + op + key + value)
- **key_len** (4 bytes): length of the key, little-endian uint32
- **val_len** (4 bytes): length of the value, little-endian uint32 (0 for deletes)
- **op** (1 byte): `0x00` = Put, `0x01` = Delete
- **key** (variable): raw key bytes
- **value** (variable): raw value bytes (empty for deletes)

**Total header size**: 13 bytes (4 + 4 + 4 + 1)

### Book reference

Study `db_solution/0105/kv_entry.go` — it uses the same layout (CRC32 + klen + vlen + deleted flag + key + value). Our version uses an `Op` byte instead of a `deleted` bool, and we use exported fields.

### What you'll build

**File**: `internal/storage/lsm/entry.go`

```go
const (
    OpPut    uint8 = 0
    OpDelete uint8 = 1
)

const entryHeaderSize = 13 // 4 (crc) + 4 (klen) + 4 (vlen) + 1 (op)

type Entry struct {
    Key   []byte
    Value []byte
    Op    uint8
}
```

Implement two methods:

**`Encode() []byte`**
1. Allocate a byte slice of size `entryHeaderSize + len(key) + len(value)`
2. Write `key_len` at offset 4 (little-endian)
3. Write `val_len` at offset 8 (little-endian)
4. Write `op` at offset 12
5. Copy `key` starting at offset 13
6. Copy `value` starting at offset `13 + len(key)`
7. Compute CRC32-IEEE of bytes `[4:]` (everything after the checksum)
8. Write the checksum at offset 0
9. Return the slice

**`Decode(r io.Reader) error`**
1. Read 13 bytes (the header)
2. If `io.EOF` — return `io.EOF` (clean end of file)
3. If `io.ErrUnexpectedEOF` — return it (partial header = corruption)
4. Extract `klen`, `vlen`, `op` from the header
5. Read `klen + vlen` bytes (the payload)
6. Compute CRC32-IEEE of `header[4:] + payload` — compare to the stored checksum
7. If mismatch — return `ErrChecksumMismatch`
8. Populate `ent.Key`, `ent.Value`, `ent.Op`

Also define:

```go
var ErrChecksumMismatch = errors.New("entry checksum mismatch")
```

### Tests to write first

**File**: `internal/storage/lsm/entry_test.go`

Write these tests before implementing:

```go
func TestEntryRoundTrip(t *testing.T) {
    // Encode an entry, decode it from a bytes.Reader, verify all fields match.
}

func TestEntryRoundTripDelete(t *testing.T) {
    // Encode a delete entry (Op=OpDelete, empty Value), decode, verify.
}

func TestEntryRoundTripEmptyKey(t *testing.T) {
    // Edge case: empty key, non-empty value.
}

func TestEntryRoundTripLargePayload(t *testing.T) {
    // A key and value of 1MB each. Verify round-trip correctness.
}

func TestEntryDecodeCorruptedChecksum(t *testing.T) {
    // Encode an entry, flip one bit in the payload, decode.
    // Expect ErrChecksumMismatch.
}

func TestEntryDecodePartialHeader(t *testing.T) {
    // Provide only 5 bytes (less than entryHeaderSize).
    // Expect io.ErrUnexpectedEOF.
}

func TestEntryDecodeEOF(t *testing.T) {
    // Provide 0 bytes (empty reader). Expect io.EOF.
}

func TestMultipleEntriesSequential(t *testing.T) {
    // Encode 100 entries into a buffer, decode all 100 sequentially.
    // Verify each one matches.
}
```

**Tip**: Use `bytes.Buffer` as both the writer (via `buf.Write(entry.Encode())`) and the reader (via `bytes.NewReader(buf.Bytes())`).

### Implementation guidance

Key things to get right:

1. **Byte order**: Use `encoding/binary.LittleEndian` consistently. CockroachDB's WAL uses little-endian. So does the book.

2. **CRC32 scope**: The checksum covers `header[4:]` (everything AFTER the checksum itself) plus the payload. This matches the book's approach in `0105/kv_entry.go`.

3. **Decode reads from `io.Reader`**: This is important — the WAL will call `Decode` repeatedly on the same file handle to read one entry after another. The reader's position advances with each call.

4. **Don't allocate inside hot paths unnecessarily**: For `Encode()`, one allocation is fine. For `Decode()`, two reads (header + payload) is fine — don't optimize prematurely.

### Checkpoint
- [ ] `go test ./internal/storage/lsm/... -run TestEntry` — all pass
- [ ] Round-trip 1000 random entries — all match
- [ ] Corrupted checksum is detected every time
- [ ] Partial reads return the correct error

---

## Chapter 3: Write-Ahead Log

### The concept

The WAL is the first line of defense against data loss. Here's the rule:

> **Every write MUST be durably recorded in the WAL BEFORE it is applied to the MemTable.**

If the process crashes after writing to the WAL but before updating the MemTable, we lose nothing — on restart, we replay the WAL and the MemTable is reconstructed.

If the process crashes mid-write to the WAL, the entry is partially written. That's why we have checksums — on replay, we detect the partial entry and stop there. All previously completed entries are safe.

```
Write flow:
                                          ┌──────────┐
   Put("name", "Alice") ──── WAL.Append ──│ WAL file │── fsync ── then ── MemTable.Put
                                          └──────────┘
                                                │
                               disk is durable after fsync
```

```
Crash recovery:
                                          ┌──────────┐
   Open() ──── WAL.ReadAll ──────────────│ WAL file │
                    │                     └──────────┘
                    ▼
            for each entry:
              MemTable.Put(entry.Key, entry.Value)
            
            MemTable is now identical to before crash
```

### Why fsync matters

Calling `file.Write()` in Go doesn't guarantee data hits disk — it might sit in the OS page cache. A power failure would lose it. `file.Sync()` (which calls `fsync` under the hood) forces the OS to flush the data to physical storage. This is expensive (~1ms per call) but necessary for durability.

**Directory fsync**: On Linux/macOS, creating a new file doesn't guarantee the directory entry is durable either. We also fsync the parent directory. See the book's `os_unix.go` for how this works.

### Book reference

Study `db_solution/0105/log.go` — it implements exactly this pattern. Key details:
- `Open()` uses `createFileSync()` which fsyncs the directory
- `Write()` calls `fp.Sync()` after every write
- `Read()` treats `io.ErrUnexpectedEOF` and `ErrBadSum` as EOF (crash recovery)

### What you'll build

**File**: `internal/storage/lsm/wal.go`

```go
type WAL struct {
    path string
    fp   *os.File
}
```

Methods:

**`OpenWAL(path string) (*WAL, error)`**
- Open (or create) the file at `path` with `os.O_RDWR|os.O_CREATE|os.O_APPEND`
- Fsync the parent directory (platform-specific — use a build-tagged helper)
- Return the `WAL`

**`(w *WAL) Append(entry *Entry) error`**
- Write `entry.Encode()` to the file
- Call `w.fp.Sync()` — this is the durability guarantee
- If either write or sync fails, return the error

**`(w *WAL) ReadAll() ([]Entry, error)`**
- Seek to the beginning of the file
- Loop: decode entries one at a time
  - `io.EOF` → clean end, return all entries collected so far
  - `io.ErrUnexpectedEOF` or `ErrChecksumMismatch` → partial/corrupted entry at the tail, **stop and return what we have** (this is crash recovery)
  - Any other error → return it (real I/O error)

**`(w *WAL) Close() error`**
- Close the file handle

**`(w *WAL) Remove() error`**
- Close the file, then `os.Remove` the path
- Called after the MemTable is successfully flushed to an SSTable

**`(w *WAL) Truncate() error`**
- Truncate the file to 0 bytes and seek to the beginning
- Alternative to Remove — reuses the same file

**File**: `internal/storage/lsm/fsync_unix.go` (build tag: `//go:build unix`)

```go
func syncDir(path string) error {
    // Open the parent directory read-only
    // Call syscall.Fsync on the directory fd
    // Close the directory fd
}
```

**File**: `internal/storage/lsm/fsync_other.go` (build tag: `//go:build !unix`)

```go
func syncDir(path string) error {
    return nil // no-op on non-Unix (Windows has different semantics)
}
```

### Tests to write first

**File**: `internal/storage/lsm/wal_test.go`

```go
func TestWALAppendAndReadAll(t *testing.T) {
    // Create a WAL in a temp directory.
    // Append 100 entries.
    // Close the WAL.
    // Reopen it.
    // ReadAll() should return exactly 100 entries, all matching.
}

func TestWALCrashRecoveryTruncatedEntry(t *testing.T) {
    // Append 10 entries to a WAL.
    // Close it.
    // Open the raw file, truncate the last 5 bytes (simulate crash mid-write).
    // Reopen the WAL.
    // ReadAll() should return 9 entries (the 10th was partial).
}

func TestWALCrashRecoveryCorruptedEntry(t *testing.T) {
    // Append 10 entries.
    // Close it.
    // Open the raw file, flip a bit in the middle of entry #5's payload.
    // Reopen the WAL.
    // ReadAll() should return 4 entries (stops at first bad checksum).
}

func TestWALEmpty(t *testing.T) {
    // Create a new WAL, immediately ReadAll().
    // Should return 0 entries, no error.
}

func TestWALTruncate(t *testing.T) {
    // Append 10 entries, Truncate(), ReadAll().
    // Should return 0 entries.
}

func TestWALAppendAfterReadAll(t *testing.T) {
    // Append 5 entries. ReadAll() returns 5.
    // Append 3 more. ReadAll() returns 8.
    // (Verify the file position is managed correctly.)
}
```

### Implementation guidance

1. **`ReadAll` is only called on startup** — you don't need to optimize it. Read the whole file sequentially.

2. **The crash recovery strategy is "truncate at first corruption"**. This means if entry #50 out of 100 is corrupted, you lose entries 50–100. This is acceptable because the WAL is only the "in-flight" data — everything that was safely flushed to SSTables before the crash is still there.

3. **fsync on every Append is expensive but correct.** Later (in Chapter 11), we'll add batching — multiple entries in one `Append` call with one fsync. For now, one fsync per entry is fine.

4. **Use `t.TempDir()`** in tests — Go automatically cleans it up.

### Checkpoint
- [ ] `go test ./internal/storage/lsm/... -run TestWAL` — all pass
- [ ] Crash recovery correctly returns all intact entries and stops at corruption
- [ ] A WAL with 10,000 entries can be replayed in under 1 second

---

## Chapter 4: MemTable

### The concept

The MemTable is an in-memory sorted data structure that accepts all incoming writes. It's the "hot" layer — fast to read, fast to write, but volatile (lost on crash, which is why the WAL exists).

**Why sorted?** Because the entire LSM Tree maintains a sorted key space. When we flush the MemTable to disk (as an SSTable in Chapter 6), the data must already be sorted. And when we merge data from multiple sources (Chapter 7), sorted input makes merging efficient (O(n) instead of O(n log n)).

**What data structure?** Two common choices:

| Structure | Write | Point Read | Sorted Iteration | Concurrency |
|-----------|-------|------------|-------------------|-------------|
| **Sorted slice** (binary search) | O(n) insert (shift elements) | O(log n) | O(n) — already sorted | Needs mutex |
| **Skip list** | O(log n) expected | O(log n) expected | O(n) | Can be lock-free |

The book uses sorted slices (simpler). For DucklingDB, we choose a **skip list from the start**. It preserves the MemTable's sorted invariant while giving us expected O(log n) insert, lookup, and seek behavior, and it keeps the implementation closer to how production LSM engines structure their mutable top layer.

### How deletes work in an LSM Tree

This is a key insight: **deletes don't remove anything.** Instead, you insert a **tombstone** — a special entry that says "this key is deleted." The tombstone propagates through the system:

1. Written to the WAL as `Entry{Op: OpDelete}`
2. Inserted into the MemTable as a tombstone
3. Flushed to the SSTable as a tombstone
4. When reading, if you encounter a tombstone, the key is "not found"
5. During compaction (Chapter 10), tombstones at the bottom level are finally removed

Why? Because there might be older copies of the key in lower SSTables. If we simply removed the key from the MemTable, a read would "fall through" and find the old value. The tombstone blocks that.

```
Read for key "name":

  MemTable:       (tombstone for "name")  ← STOP HERE. Key is deleted.
  SSTable L0:     "name" = "Alice"         ← Never reached.
  SSTable L1:     "name" = "Bob"           ← Never reached.
```

### Book reference

The closest reference in the book is still `db_solution/0603/sorted_array.go`, not because we're copying its data structure, but because it defines the MemTable semantics we still want: ordered keys, `Seek`, iteration, and tombstone-aware delete behavior. We'll keep those semantics while implementing them with a skip list instead of a sorted array.

### What you'll build

**File**: `internal/storage/lsm/memtable.go`

```go
type MemTable struct {
    head   *memNode
    tail   *memNode
    level  int
    length int
    size   int // approximate byte size of all entries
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

Methods:

**`(m *MemTable) Put(key, value []byte)`**
- Traverse the skip list from top level to bottom to find the insertion path
- If the key exists: replace the value, clear tombstone, update `m.size`
- If not found: create a new node with a random level, splice it into the list, update `m.size`

**`(m *MemTable) Delete(key []byte)`**
- Traverse the skip list to find the key
- If found: mark as tombstone, set value to nil, update `m.size`
- If not found: insert a new tombstone node so lower SSTable values are shadowed

**`(m *MemTable) Get(key []byte) (value []byte, found bool, tombstone bool)`**
- Traverse the skip list to find the key
- If found and not a tombstone: return `(value, true, false)`
- If found and is a tombstone: return `(nil, true, true)` — the key exists but is deleted
- If not found: return `(nil, false, false)`
- The three-way return is important — callers need to distinguish "key doesn't exist here" from "key was explicitly deleted"

**`(m *MemTable) Size() int`**
- Return `m.size` — the approximate byte count of all entries

**`(m *MemTable) Len() int`**
- Return the number of nodes (including tombstones)

**`(m *MemTable) NewIterator() *MemTableIterator`**
- Return an iterator over all entries in sorted order

**`MemTableIterator`**:
- `Seek(key []byte) bool` — top-down skip-list search, position at first key >= target
- `Next() bool` — follow the level-0 forward pointer
- `Prev() bool` — follow the backward pointer
- `Valid() bool` — is the iterator at a valid position?
- `Key() []byte` — current key
- `Value() []byte` — current value
- `IsTombstone() bool` — is the current entry a tombstone?
- `Close()` — no-op for MemTable (no resources to release)

### Tests to write first

**File**: `internal/storage/lsm/memtable_test.go`

```go
func TestMemTablePutAndGet(t *testing.T) {
    // Put 10 keys, Get each one. All found with correct values.
}

func TestMemTableOverwrite(t *testing.T) {
    // Put "k1"="v1", then Put "k1"="v2". Get returns "v2".
}

func TestMemTableDelete(t *testing.T) {
    // Put "k1"="v1", Delete "k1".
    // Get returns found=true, tombstone=true (key is explicitly deleted).
}

func TestMemTableDeleteNonExistent(t *testing.T) {
    // Delete "k1" (never inserted).
    // Get returns found=true, tombstone=true.
    // (A tombstone is inserted even for keys that didn't exist —
    //  because the key might exist in a lower SSTable.)
}

func TestMemTableGetMiss(t *testing.T) {
    // Get a key that was never Put or Deleted.
    // Returns found=false, tombstone=false.
}

func TestMemTableIteratorSorted(t *testing.T) {
    // Put keys in random order: "delta", "alpha", "charlie", "bravo".
    // Iterate from beginning to end.
    // Keys come out in sorted order: "alpha", "bravo", "charlie", "delta".
}

func TestMemTableIteratorSeek(t *testing.T) {
    // Put "a", "c", "e", "g".
    // Seek("d") → iterator points at "e" (first key >= "d").
    // Seek("c") → iterator points at "c" (exact match).
    // Seek("z") → iterator is invalid (no key >= "z").
}

func TestMemTableIteratorPrev(t *testing.T) {
    // Put "a", "b", "c". Seek("c"), then Prev(). Points at "b".
}

func TestMemTableIteratorIncludesTombstones(t *testing.T) {
    // Put "a", "b", "c". Delete "b".
    // Iterate: see "a", "b" (tombstone), "c".
    // This is important — the merge iterator needs to see tombstones.
}

func TestMemTableSize(t *testing.T) {
    // Put keys with known sizes. Verify Size() returns the expected total.
    // Overwrite a key with a longer value. Verify Size() increases.
}
```

### Implementation guidance

1. **Search path**: Walk from the highest populated level down to level 0. At each level, move forward while the next key is still `< target`. Record the predecessor at each level so you can splice a new node in if the key does not exist.

2. **Random levels**: Use geometric random levels (for example, flipping a coin until it comes up false, capped at a max level like 16 or 32). This is the probabilistic balancing mechanism of the skip list.

3. **Size tracking**: On every `Put`, add `len(key) + len(value)` for new nodes. On overwrite, subtract the old value size first. This doesn't need to be exact — it's used to decide when to flush.

4. **Tombstones in iteration**: The iterator MUST include tombstones. This is not a bug — it's by design. The merge iterator (Chapter 7) needs to see tombstones to prevent deleted keys from "leaking through" from lower levels.

### Checkpoint
- [ ] `go test ./internal/storage/lsm/... -run TestMemTable` — all pass
- [ ] Insert 10,000 keys in random order, iterate — all come out sorted
- [ ] Tombstones are visible to the iterator
- [ ] `Size()` accurately tracks byte usage

---

## Chapter 5: Basic KV Engine

### The concept

Now we wire the MemTable and WAL together into a working key-value store. This is the simplest possible engine that satisfies the `Engine` interface — it stores everything in memory but survives crashes by replaying the WAL.

```
┌─────────────────────────────────────────────────┐
│                  BasicKV Engine                  │
│                                                 │
│  Write path:   WAL.Append(entry)                │
│                   then                          │
│                MemTable.Put(key, value)          │
│                                                 │
│  Read path:    MemTable.Get(key)                │
│                                                 │
│  Open:         WAL.ReadAll()                    │
│                   then                          │
│                for each entry: MemTable.Put()    │
│                                                 │
└─────────────────────────────────────────────────┘
```

This is NOT the final LSM engine — it has no SSTables, no compaction, no levels. The MemTable grows without bound. But it's a fully correct, durable KV store that we can test against. We'll evolve it into the full LSM in Chapters 6–11.

### Book reference

Study `db_solution/0105/kv.go` — same pattern: WAL + in-memory map. Our version uses the sorted MemTable instead of a hash map, and implements the `Engine` interface.

### What you'll build

**File**: `internal/storage/lsm/basic_kv.go`

```go
type BasicKV struct {
    dir string
    wal *WAL
    mem *MemTable
}
```

**`OpenBasicKV(dir string) (*BasicKV, error)`**
1. Create the directory if it doesn't exist (`os.MkdirAll`)
2. Open the WAL at `<dir>/wal`
3. Call `wal.ReadAll()` to get all persisted entries
4. Create a new MemTable
5. Replay entries into the MemTable: for each entry, if `Op == OpPut` → `mem.Put`, if `Op == OpDelete` → `mem.Delete`
6. Return the `BasicKV`

**`(kv *BasicKV) Put(key, value []byte) error`**
1. `kv.wal.Append(&Entry{Key: key, Value: value, Op: OpPut})`
2. If error → return it (the write is not durable, don't update MemTable)
3. `kv.mem.Put(key, value)`
4. Return nil

**`(kv *BasicKV) Get(key []byte) ([]byte, error)`**
1. `value, found, tombstone := kv.mem.Get(key)`
2. If `found && !tombstone` → return `value, nil`
3. Otherwise → return `nil, ErrKeyNotFound`

**`(kv *BasicKV) Delete(key []byte) error`**
1. `kv.wal.Append(&Entry{Key: key, Op: OpDelete})`
2. If error → return it
3. `kv.mem.Delete(key)`
4. Return nil

**`(kv *BasicKV) NewIterator() (Iterator, error)`**
- Return the MemTable's iterator, wrapped to skip tombstones (for now, a simple wrapper that calls `Next()` until `IsTombstone()` is false)

**`(kv *BasicKV) NewBatch() Batch`**
- Return a `basicBatch` that accumulates entries and writes them all to the WAL in one call + one fsync

**`(kv *BasicKV) Close() error`**
- Close the WAL

### Tests to write first

**File**: `internal/storage/lsm/basic_kv_test.go`

```go
func TestBasicKVPutAndGet(t *testing.T) {
    // Open a BasicKV, Put 10 keys, Get each one.
}

func TestBasicKVDelete(t *testing.T) {
    // Put "k1", delete "k1", Get → ErrKeyNotFound.
}

func TestBasicKVPersistence(t *testing.T) {
    // Open a BasicKV, Put 100 keys, Close.
    // Reopen the same directory.
    // Get all 100 keys — all present with correct values.
}

func TestBasicKVCrashRecovery(t *testing.T) {
    // Open a BasicKV, Put 50 keys, Close.
    // Corrupt the WAL's last entry (truncate 5 bytes).
    // Reopen. 49 keys should be present.
}

func TestBasicKVDeletePersistence(t *testing.T) {
    // Open, Put "k1", Delete "k1", Close.
    // Reopen. Get "k1" → ErrKeyNotFound.
}

func TestBasicKVIterator(t *testing.T) {
    // Put "c", "a", "b". Iterator should yield "a", "b", "c".
    // Tombstones should be skipped.
}

func TestBasicKVBatch(t *testing.T) {
    // Create a batch, add 5 Puts, Commit.
    // All 5 keys are readable.
}

func TestBasicKVImplementsEngine(t *testing.T) {
    // Compile-time check:
    var _ storage.Engine = (*BasicKV)(nil)
}
```

### Implementation guidance

1. **WAL-first, MemTable-second**: This is the cardinal rule. If the WAL append fails, do NOT update the MemTable. The MemTable must always be reconstructable from the WAL.

2. **Iterator tombstone filtering**: The simplest approach is a wrapper:

    ```go
    type noTombstoneIterator struct {
        inner *MemTableIterator
    }

    func (it *noTombstoneIterator) Next() bool {
        for it.inner.Next() {
            if !it.inner.IsTombstone() {
                return true
            }
        }
        return false
    }
    ```

3. **Batch implementation**: A batch collects `[]Entry` in memory, then writes them all to the WAL in one `Encode` → `Write` → `Sync` cycle. This amortizes the fsync cost.

4. **`TestBasicKVImplementsEngine`**: This is a compile-time interface check. If `BasicKV` doesn't implement `Engine`, the test won't compile. Add this pattern to every implementation.

### Checkpoint
- [ ] `go test ./internal/storage/lsm/... -run TestBasicKV` — all pass
- [ ] Persistence works: Put, close, reopen, all data present
- [ ] Crash recovery works: truncated WAL → all intact entries recovered
- [ ] The `BasicKV` satisfies the `Engine` interface
- [ ] `go test ./internal/storage/lsm/... -race` — no data races

**Congratulations — you have a working, durable key-value store.** It's limited (everything in memory, no compaction), but it's correct and crash-safe. The next phase turns it into a real LSM Tree.

---

# Phase B: SSTable + Multi-Level LSM + Compaction

Our BasicKV has a problem: the MemTable grows forever. If you write 10GB of data, you need 10GB of RAM. We need to flush data to disk periodically and organize it into sorted, immutable files.

---

## Chapter 6: SSTable — Sorted Files on Disk

### The concept

An SSTable (Sorted String Table) is an immutable, sorted file on disk. Once written, it never changes — you only create new ones (during flush or compaction) and delete old ones.

**Why immutable?** Because immutability is simple and safe:
- No file locking needed — anyone can read at any time
- No corruption risk from partial updates
- Easy to reason about — the file either exists or it doesn't

**Why sorted?** Because sorted data enables:
- Binary search for point lookups: O(log n) instead of O(n)
- Efficient merging of multiple SSTables (merge sort — O(n))
- Range scans by iterating sequentially

### The SSTable file format

We'll use a simple flat-record format (following the book). Each SSTable file has:

```
┌─────────────────────────────────────────────────────────┐
│                   SSTable File Layout                    │
│                                                         │
│  ┌─────────────────────────────────────────────┐        │
│  │              Data Section                    │        │
│  │  Record 0: [klen:4][vlen:4][tomb:1][key][val]│        │
│  │  Record 1: [klen:4][vlen:4][tomb:1][key][val]│        │
│  │  ...                                        │        │
│  │  Record N-1                                  │        │
│  └─────────────────────────────────────────────┘        │
│                                                         │
│  ┌─────────────────────────────────────────────┐        │
│  │              Index Section                   │        │
│  │  Offset 0:  int64 (byte position of record 0)│       │
│  │  Offset 1:  int64 (byte position of record 1)│       │
│  │  ...                                        │        │
│  │  Offset N-1                                  │        │
│  └─────────────────────────────────────────────┘        │
│                                                         │
│  ┌─────────────────────────────────────────────┐        │
│  │              Footer (16 bytes)               │        │
│  │  [record_count: 8 bytes, uint64 LE]          │        │
│  │  [index_offset: 8 bytes, uint64 LE]          │        │
│  └─────────────────────────────────────────────┘        │
└─────────────────────────────────────────────────────────┘
```

**Reading an SSTable**:
1. Read the last 16 bytes (footer) → get `record_count` and `index_offset`
2. Read from `index_offset` to `footer_start` → the offset array
3. To find a key: binary search on offsets, read the key at each candidate position

### Book reference

Study `db_solution/0601/sorted_file.go` (`CreateFromSorted`) and `db_solution/0602/sorted_file.go` (`Open`, `Seek`). The book uses `nkeys` + offsets + records. Our layout is equivalent with a footer added for easier parsing.

### What you'll build

**File**: `internal/storage/lsm/sstable_writer.go`

```go
type SSTableWriter struct {
    fp      *os.File
    offsets []int64
    count   uint64
}
```

**`NewSSTableWriter(path string) (*SSTableWriter, error)`** — create the file

**`(w *SSTableWriter) Add(key, value []byte, tombstone bool) error`**
- Record the current file offset in `w.offsets`
- Write: `[klen:4][vlen:4][tombstone:1][key][value]`
- Increment `w.count`
- **Caller is responsible for adding keys in sorted order.** The writer does not sort.

**`(w *SSTableWriter) Finish() error`**
- Write the index section (all offsets as little-endian int64s)
- Write the footer (record_count, index_offset)
- Fsync and close the file

**File**: `internal/storage/lsm/sstable_reader.go`

```go
type SSTableReader struct {
    fp      *os.File
    path    string
    offsets []int64
    count   int
}
```

**`OpenSSTable(path string) (*SSTableReader, error)`**
- Open the file
- Read the footer (last 16 bytes) → record_count, index_offset
- Read the offset array into memory
- The file stays open for reads

**`(r *SSTableReader) Get(key []byte) ([]byte, bool, error)`**
- Binary search on `r.offsets`: at each candidate, seek to the offset, read the key, compare
- If found and not a tombstone → return the value
- If found and is a tombstone → return not-found (key is deleted)
- If not found → return not-found

**`(r *SSTableReader) NewIterator() *SSTableIterator`**
- Returns an iterator that supports `Seek`, `Next`, `Prev`, `Valid`, `Key`, `Value`, `IsTombstone`

**`(r *SSTableReader) Close() error`** — close the file handle

### Tests to write first

**File**: `internal/storage/lsm/sstable_test.go`

```go
func TestSSTableWriteAndRead(t *testing.T) {
    // Write 1000 sorted key-value pairs using SSTableWriter.
    // Open with SSTableReader.
    // Get every key — all found with correct values.
}

func TestSSTableGet_NotFound(t *testing.T) {
    // Write keys "a", "c", "e".
    // Get("b") → not found. Get("d") → not found. Get("z") → not found.
}

func TestSSTableGet_Tombstone(t *testing.T) {
    // Write "a"=value, "b"=tombstone, "c"=value.
    // Get("b") → not found (tombstone).
}

func TestSSTableIterator_FullScan(t *testing.T) {
    // Write 100 keys. Iterate from start to end. All 100 in sorted order.
}

func TestSSTableIterator_Seek(t *testing.T) {
    // Write "a", "c", "e", "g".
    // Seek("d") → points at "e".
    // Seek("c") → points at "c".
    // Seek("z") → invalid.
}

func TestSSTableIterator_Prev(t *testing.T) {
    // Write "a", "b", "c". Seek("c"), Prev() → points at "b".
}

func TestSSTableIterator_IncludesTombstones(t *testing.T) {
    // Write "a", "b"(tombstone), "c".
    // Iterate: see all three. IsTombstone() is true for "b".
}

func TestSSTableEmpty(t *testing.T) {
    // Write 0 keys. Open. Get anything → not found. Iterator is invalid immediately.
}

func TestSSTableLargeFile(t *testing.T) {
    // Write 100,000 keys. Verify Get works for random keys.
    // Verify binary search efficiency (should not scan all records).
}
```

### Implementation guidance

1. **Binary search on offsets**: You don't need to read every record for a lookup. Read the key at `offsets[mid]`, compare, go left or right. This is O(log n) disk reads — fast.

2. **Reading a record at an offset**: Seek to the offset, read 9 bytes (klen + vlen + tombstone flag), then read `klen + vlen` bytes for the key and value.

3. **Iterator state**: The SSTable iterator holds a position (index into offsets). `Seek` does binary search. `Next` increments the index and reads the record. `Prev` decrements.

4. **File handle management**: The `SSTableReader` keeps the file open for its lifetime. This is fine — we'll have at most a handful of open SSTables (one per level).

### Checkpoint
- [ ] `go test ./internal/storage/lsm/... -run TestSSTable` — all pass
- [ ] Write 100,000 keys, binary search finds any key in < 20 reads
- [ ] Tombstones are stored and correctly identified
- [ ] Empty SSTable doesn't crash

---

## Chapter 7: Merge Iterator

### The concept

This is the most important data structure in the LSM Tree. When you read a key, it might be in the MemTable, or in any of the SSTables across multiple levels. The merge iterator combines all these sorted sources into **one unified sorted stream**.

```
Sources (each sorted individually):

  MemTable:    a=1   c=3   e=5
  SSTable L0:  a=0   b=2   d=4
  SSTable L1:  a=X   b=Y   c=Z   f=6

Merged output (one sorted stream):

  a=1  b=2  c=3  d=4  e=5  f=6
  ▲         ▲
  │         └── MemTable version wins over SSTable L1 version
  └── MemTable version wins over both SSTables
```

**Key rule: newer sources win.** If the same key exists in the MemTable (newest) and an SSTable (older), the MemTable's version is the one you return. This is why sources are ordered — source[0] is newest, source[N-1] is oldest.

**Tombstone handling**: The merge iterator does NOT skip tombstones itself. It surfaces them. A separate `DeletedFilterIterator` wrapper skips tombstones for the end user. Why separate? Because compaction (Chapter 10) needs to see tombstones to propagate them down levels.

### Book reference

Study `db_solution/0604/merge.go` — the `MergedSortedKV` type. It holds an array of iterators and picks the smallest key on each `Next()` call, skipping duplicate keys from lower-priority sources.

### What you'll build

**File**: `internal/storage/lsm/iterator.go`

**`MergeIterator`**:
- Holds `[]Iterator` (sorted newest-to-oldest)
- On `Seek(key)`: seek ALL sub-iterators to the target, then find which one has the smallest current key
- On `Next()`: advance the current winner (and any other iterators pointing at the same key — to deduplicate), then find the new smallest
- On `Key()`/`Value()`/`IsTombstone()`: return the current winner's data
- **Duplicate key resolution**: when multiple iterators point at the same key, the one with the lowest index (newest) wins. Advance all others past that key.

**`DeletedFilterIterator`**:
- Wraps any `Iterator`
- On `Seek`/`Next`: skip forward past any tombstones
- On `Prev`: skip backward past any tombstones
- The caller never sees tombstones

### Think through this example carefully

```
Sources:
  iter[0] (MemTable):    "b"=tombstone   "d"="4"
  iter[1] (SSTable L0):  "a"="1"   "b"="2"   "c"="3"

MergeIterator.Seek("a"):
  iter[0] seeks to "b" (first key >= "a")
  iter[1] seeks to "a" (exact match)
  smallest key is "a" from iter[1]
  → Key()="a", Value()="1"

MergeIterator.Next():
  advance iter[1] from "a" to "b"
  now: iter[0]="b"(tombstone), iter[1]="b"(value "2")
  both have key "b" — iter[0] wins (newer)
  advance iter[1] past "b" to "c"
  → Key()="b", IsTombstone()=true

MergeIterator.Next():
  advance iter[0] from "b" to "d"
  now: iter[0]="d", iter[1]="c"
  smallest is "c" from iter[1]
  → Key()="c", Value()="3"

MergeIterator.Next():
  advance iter[1] from "c" past end (invalid)
  only iter[0] is valid at "d"
  → Key()="d", Value()="4"
```

If wrapped in `DeletedFilterIterator`, the output is: `a=1, c=3, d=4` (tombstone "b" is skipped).

### Tests to write first

**File**: `internal/storage/lsm/iterator_test.go`

```go
func TestMergeIterator_SingleSource(t *testing.T) {
    // One source with 5 keys. Merge iterator behaves like the source directly.
}

func TestMergeIterator_TwoSourcesNoOverlap(t *testing.T) {
    // Source 0: "a", "c", "e". Source 1: "b", "d", "f".
    // Merged: "a", "b", "c", "d", "e", "f".
}

func TestMergeIterator_DuplicateKeyNewerWins(t *testing.T) {
    // Source 0 (newer): "a"="new". Source 1 (older): "a"="old".
    // Merged: "a"="new".
}

func TestMergeIterator_TombstoneHidesOlderValue(t *testing.T) {
    // Source 0: "a"=tombstone. Source 1: "a"="old_value".
    // Raw merge: "a" is tombstone (source 0 wins).
    // With DeletedFilterIterator: "a" is skipped entirely.
}

func TestMergeIterator_ThreeSources(t *testing.T) {
    // Source 0: "b"="2". Source 1: "a"="1", "c"="3". Source 2: "a"="0", "d"="4".
    // Merged: "a"="1" (source 1 wins), "b"="2", "c"="3", "d"="4".
}

func TestMergeIterator_Seek(t *testing.T) {
    // Two sources with keys. Seek to a key in the middle. Verify correct position.
}

func TestMergeIterator_Prev(t *testing.T) {
    // Seek to a key, then Prev(). Verify correct backward movement.
}

func TestDeletedFilterIterator(t *testing.T) {
    // Source with: "a"=val, "b"=tombstone, "c"=val, "d"=tombstone, "e"=val.
    // DeletedFilterIterator yields: "a", "c", "e".
}

func TestDeletedFilterIterator_SeekLandsOnTombstone(t *testing.T) {
    // Source: "a"=val, "b"=tombstone, "c"=val.
    // Seek("b") → lands on "b" (tombstone) → filter skips to "c".
}
```

### Implementation guidance

1. **Finding the smallest key**: After each `Seek`/`Next`, scan all valid iterators to find the one with the smallest current key. For N sources, this is O(N) per step. A min-heap would be O(log N), but with 5–10 levels, O(N) is fine.

2. **Deduplication**: When advancing past a key, advance ALL iterators that currently point at that key. Otherwise you'd see the same key twice from different sources.

3. **`Prev()` is trickier**: You need to find the largest key that is less than the current key. One approach: track all valid iterators, find the one with the largest key that's still less than `current`.

4. **Test with `MemTable` iterators**: You don't need SSTables to test the merge iterator. Create MemTables with known data and pass their iterators.

### Checkpoint
- [ ] `go test ./internal/storage/lsm/... -run TestMergeIterator` — all pass
- [ ] `go test ./internal/storage/lsm/... -run TestDeletedFilter` — all pass
- [ ] Newer sources always win for duplicate keys
- [ ] Tombstones from newer sources block older values

---

## Chapter 8: Bloom Filters

### The concept

When you call `Get("key123")`, the engine must check the MemTable and then every SSTable. Most SSTables won't contain the key — but you still pay a disk read to find out. A bloom filter is a probabilistic data structure that answers "is this key **definitely NOT** in this SSTable?" without reading any data blocks.

- **"Probably yes"**: The key might be in this SSTable. Read the data to find out.
- **"Definitely no"**: The key is NOT in this SSTable. Skip it entirely. Zero disk reads.

False positive rate of ~1% means that for every 100 `Get` calls on missing keys, only 1 triggers an unnecessary disk read. The other 99 are free.

### How bloom filters work

A bloom filter is a bit array of `m` bits, initially all zeros, with `k` hash functions.

**Adding a key**: Compute `k` hash values. Set each corresponding bit to 1.

**Testing a key**: Compute `k` hash values. If ALL corresponding bits are 1, return "maybe." If ANY bit is 0, return "definitely not."

```
Insert "alice":  hash1=3, hash2=7, hash3=11
  Bit array: 000100010001000...

Insert "bob":    hash1=1, hash2=7, hash3=14
  Bit array: 010100010001010...

Test "charlie":  hash1=3, hash2=5, hash3=11
  Bits 3=1, 5=0, 11=1 → bit 5 is 0 → DEFINITELY NOT in set

Test "alice":    hash1=3, hash2=7, hash3=11
  Bits 3=1, 7=1, 11=1 → all set → MAYBE in set (could be false positive)
```

**Choosing parameters**: For a false positive rate `p` with `n` keys:
- `m = -n * ln(p) / (ln2)^2` bits
- `k = (m/n) * ln2` hash functions
- For p=0.01 and n=10,000: m ≈ 95,851 bits (12KB), k ≈ 7

### What you'll build

**File**: `internal/storage/lsm/bloom.go`

```go
type BloomFilter struct {
    bits    []byte  // bit array
    numHash uint32  // number of hash functions (k)
}
```

**`NewBloomFilter(numKeys int, falsePositiveRate float64) *BloomFilter`**
- Calculate `m` and `k` from the formulas above
- Allocate the bit array

**`(bf *BloomFilter) Add(key []byte)`**
- Hash the key `k` times (use double-hashing: `h(i) = h1 + i*h2` where h1 and h2 are two independent hashes)
- Set each bit

**`(bf *BloomFilter) MayContain(key []byte) bool`**
- Hash the key `k` times, test each bit
- All set → return true. Any unset → return false.

**`(bf *BloomFilter) Encode() []byte`** and **`DecodeBloomFilter(data []byte) *BloomFilter`**
- For serializing into the SSTable file

**Integration**: Update `SSTableWriter.Finish()` to write the bloom filter before the footer. Update `SSTableReader.Get()` to check the bloom filter before doing binary search.

### Tests to write first

**File**: `internal/storage/lsm/bloom_test.go`

```go
func TestBloomFilter_NoFalseNegatives(t *testing.T) {
    // Add 10,000 keys. Test all 10,000. ALL must return MayContain=true.
    // (A false negative is a bug — bloom filters must never have them.)
}

func TestBloomFilter_FalsePositiveRate(t *testing.T) {
    // Add 10,000 keys. Test 10,000 DIFFERENT keys (that were not added).
    // Count how many return MayContain=true (false positives).
    // Assert false positive rate < 2% (we target 1%).
}

func TestBloomFilter_RoundTrip(t *testing.T) {
    // Add keys, Encode, Decode into a new BloomFilter.
    // All original keys still return MayContain=true.
}

func TestBloomFilter_Empty(t *testing.T) {
    // Empty bloom filter. MayContain(anything) → false.
}
```

### Implementation guidance

1. **Double hashing**: Instead of `k` independent hash functions, use two hashes from `hash/crc32` and `hash/fnv`, then derive k hashes: `h(i) = (h1 + i*h2) % m`. This is a standard trick.

2. **Bit manipulation**: Bit `n` lives at byte `n/8`, position `n%8`. Set: `bits[n/8] |= 1 << (n%8)`. Test: `bits[n/8] & (1 << (n%8)) != 0`.

3. **SSTable integration**: The bloom filter is checked ONLY in `Get()`, not in the iterator. Range scans bypass the bloom filter because they need to see all keys in the range.

### Checkpoint
- [ ] `go test ./internal/storage/lsm/... -run TestBloomFilter` — all pass
- [ ] Zero false negatives
- [ ] False positive rate < 2%
- [ ] SSTable `Get()` on a missing key avoids reading data (when bloom filter says "definitely not")

---

## Chapter 9: Crash-Safe Metadata

### The concept

The LSM engine needs to know which SSTable files exist and what level they belong to. This metadata must survive crashes. If we crash between writing a new SSTable and updating the metadata, we need to recover to a consistent state.

**The dual-slot strategy**: We maintain two copies of the metadata file (`meta0` and `meta1`). Each write goes to the OLDER slot. If we crash mid-write, the other slot still has the last valid metadata. On startup, read both slots and use the one with the higher version number.

```
Normal operation:
  meta0: version=5, sstables=[L0: file_5, L1: file_3, file_4]
  meta1: version=4, sstables=[L0: file_4, L1: file_3]     ← stale, but valid

Write new metadata (version=6):
  Write to meta1 (the older one):
  meta1: version=6, sstables=[L0: file_5, file_6, L1: file_3, file_4]
  meta0: version=5 ← now the stale one

Crash during write to meta1:
  meta1: [corrupted — partial write]
  meta0: version=5 ← still valid! Use this.
```

### Book reference

Study `db_solution/0703/metadata.go` — the `KVMetaStore` with dual slots, CRC32 checksums, and JSON-encoded metadata.

### What you'll build

**File**: `internal/storage/lsm/metadata.go`

```go
type MetaData struct {
    Version uint64              // monotonically increasing
    Levels  [][]string          // Levels[0] = L0 filenames, Levels[1] = L1, etc.
}

type MetaStore struct {
    slots [2]metaSlot
}

type metaSlot struct {
    path string
    fp   *os.File
    data MetaData
}
```

**`OpenMetaStore(dir string) (*MetaStore, error)`**
- Open (or create) `<dir>/meta0` and `<dir>/meta1`
- Read and validate both slots
- The slot with the higher valid version is "current"

**`(ms *MetaStore) Get() MetaData`**
- Return the current slot's data

**`(ms *MetaStore) Set(data MetaData) error`**
- Write to the OLDER slot (the one with the lower version)
- Format: `[crc32:4][json_len:4][json_data...]`
- Fsync after write
- Update the in-memory state

**`(ms *MetaStore) Close() error`** — close both file handles

### File format for each slot

```
[CRC32: 4 bytes][payload_len: 4 bytes][JSON payload: variable]
```

The CRC32 covers `[payload_len][JSON payload]`. On read, if the CRC doesn't match, the slot is invalid — use the other one.

### Tests to write first

**File**: `internal/storage/lsm/metadata_test.go`

```go
func TestMetaStore_SaveAndLoad(t *testing.T) {
    // Save metadata with version=1. Close. Reopen. Get() returns version=1.
}

func TestMetaStore_MultipleVersions(t *testing.T) {
    // Save version=1, then version=2, then version=3.
    // Get() returns version=3.
}

func TestMetaStore_CorruptOneSlot(t *testing.T) {
    // Save version=1 (goes to slot with lower version).
    // Save version=2 (goes to the other slot).
    // Corrupt the file for version=2.
    // Reopen. Get() returns version=1 (the surviving slot).
}

func TestMetaStore_EmptyOnFirstOpen(t *testing.T) {
    // First open ever — both slots are empty.
    // Get() returns empty MetaData (version=0, no levels).
}

func TestMetaStore_AlternatesSlots(t *testing.T) {
    // Save 10 versions. Verify that writes alternate between meta0 and meta1.
}
```

### Checkpoint
- [ ] `go test ./internal/storage/lsm/... -run TestMetaStore` — all pass
- [ ] Corruption of one slot → the other slot is used
- [ ] Versions always increase

---

## Chapter 10: Compaction

### The concept

Without compaction, the LSM Tree accumulates SSTables forever. Reads get slower (more files to check), disk usage grows unboundedly, and tombstones never get cleaned up. Compaction merges SSTables to fix all three problems.

**How levels work**:
- **L0**: Receives flushed MemTables. SSTables in L0 **may have overlapping key ranges** (because each MemTable is flushed independently).
- **L1, L2, ...**: SSTables within each level have **non-overlapping key ranges**. This is maintained by compaction.

**When to compact**: When a level has "too much" data compared to the next level. The book uses a **growth factor**: if `size(L0) > size(L1) * growth_factor`, merge L0 into L1.

**How compaction works**:
1. Select SSTables from level N
2. Find all overlapping SSTables in level N+1
3. Merge them all using the merge iterator
4. Write new SSTables into level N+1
5. Update metadata atomically
6. Delete old SSTables

```
Before compaction:
  L0: [a-e], [b-d], [c-g]    ← overlapping ranges
  L1: [a-m], [n-z]

Compact L0 into L1:
  Merge: [a-e] + [b-d] + [c-g] + [a-m]  (overlapping with L0's range a-g)
  Result: new SSTable [a-m'] with all keys merged, duplicates resolved

After compaction:
  L0: (empty)
  L1: [a-m'], [n-z]          ← non-overlapping
```

### Book reference

Study `db_solution/0703/kv.go` (`Compact` method) and `db_solution/0704/` (tombstone stripping at bottom level).

### What you'll build

**File**: `internal/storage/lsm/compaction.go`

```go
type Compactor struct {
    dir       string
    meta      *MetaStore
    nextFile  uint64  // monotonically increasing file ID
}
```

**`(c *Compactor) FlushMemTable(mem *MemTable, walPath string) error`**
1. Create a new SSTable from the MemTable's iterator (using `SSTableWriter`)
2. Update metadata: add the new SSTable to L0
3. Remove (or truncate) the WAL

**`(c *Compactor) MaybeCompact(tables [][]*SSTableReader) error`**
1. Check the growth factor for each level
2. If any level exceeds the threshold, compact it

**`(c *Compactor) CompactLevel(level int, tables [][]*SSTableReader) error`**
1. Find the key range of all SSTables at `level`
2. Find all overlapping SSTables at `level + 1`
3. Create a merge iterator over all selected SSTables
4. If this is the bottom level: filter out tombstones (they have nowhere to propagate)
5. Write new SSTables via `SSTableWriter`
6. Update metadata atomically
7. Delete old SSTable files

### Tests to write first

**File**: `internal/storage/lsm/compaction_test.go`

```go
func TestCompactor_FlushMemTable(t *testing.T) {
    // Create a MemTable with 100 keys.
    // Flush it. Verify an L0 SSTable file was created.
    // Verify metadata has the new file.
}

func TestCompactor_CompactL0IntoL1(t *testing.T) {
    // Create 3 overlapping L0 SSTables.
    // Compact. L0 should be empty. L1 should have non-overlapping SSTables.
    // All keys from L0 are readable in L1.
}

func TestCompactor_DuplicateKeyResolution(t *testing.T) {
    // L0 has "a"="new". L1 has "a"="old".
    // Compact. Result has "a"="new" only.
}

func TestCompactor_TombstoneStrippingAtBottomLevel(t *testing.T) {
    // Only one level with "a"=tombstone and "b"=value.
    // Compact (bottom level). Result has only "b". Tombstone for "a" is gone.
}

func TestCompactor_TombstonePreservedAboveBottomLevel(t *testing.T) {
    // L0 has "a"=tombstone. L1 has "a"="old".
    // Compact L0 into L1. Tombstone is preserved in L1 (because L2 might have "a").
    // ...unless L1 IS the bottom level, in which case strip it.
}

func TestCompactor_CrashSafety(t *testing.T) {
    // Compact, but simulate crash before metadata update.
    // Old SSTables and old metadata should still be valid.
}
```

### Checkpoint
- [ ] `go test ./internal/storage/lsm/... -run TestCompactor` — all pass
- [ ] After compaction, each level has non-overlapping key ranges
- [ ] Tombstones are stripped at the bottom level
- [ ] Metadata is updated atomically

---

## Chapter 11: Full LSM Engine

### The concept

Now we wire everything together. The `LSMEngine` replaces `BasicKV` and implements the `Engine` interface with full LSM Tree semantics:

```
┌──────────────────────────────────────────────────────────────┐
│                       LSMEngine                              │
│                                                              │
│  Write: WAL.Append → MemTable.Put                            │
│         if MemTable.Size() > threshold:                      │
│           freeze MemTable → flush to L0 SSTable              │
│           create new MemTable + WAL                          │
│                                                              │
│  Read:  MergeIterator over:                                  │
│           MemTable → L0 SSTables → L1 SSTables → ...        │
│         DeletedFilterIterator (skip tombstones)              │
│                                                              │
│  Background: Compactor checks levels, merges when needed     │
│                                                              │
│  Open:  MetaStore.Load() → open all SSTables                │
│         WAL.ReadAll() → replay into MemTable                 │
│                                                              │
│  Close: flush MemTable → close all SSTables → close WAL      │
└──────────────────────────────────────────────────────────────┘
```

### What you'll build

**File**: `internal/storage/lsm/options.go`

```go
type LSMOptions struct {
    Dir                  string
    MemTableThreshold    int     // flush when MemTable exceeds this (default: 4MB)
    L0CompactionTrigger  int     // compact L0 when it has this many SSTables (default: 4)
    LevelGrowthFactor    int     // max ratio between level sizes (default: 10)
    BloomFilterFPRate    float64 // target false positive rate (default: 0.01)
}
```

**File**: `internal/storage/lsm/lsm.go`

This is the integration chapter. Build `LSMEngine` by composing all the pieces. The key method signatures match the `Engine` interface.

### Tests to write first

**File**: `internal/storage/lsm/lsm_test.go`

```go
func TestLSMEngine_ImplementsEngine(t *testing.T) {
    var _ storage.Engine = (*LSMEngine)(nil)
}

func TestLSMEngine_BasicPutGet(t *testing.T) {
    // Put 100 keys. Get all 100. Correct values.
}

func TestLSMEngine_Persistence(t *testing.T) {
    // Put 10,000 keys. Close. Reopen. All keys present.
}

func TestLSMEngine_MemTableFlush(t *testing.T) {
    // Set threshold to 1KB. Write enough data to trigger a flush.
    // Verify: SSTable file exists on disk. Data is still readable.
}

func TestLSMEngine_Compaction(t *testing.T) {
    // Write enough data to trigger multiple flushes and at least one compaction.
    // All data is still readable. L1 has non-overlapping SSTables.
}

func TestLSMEngine_DeleteAndCompact(t *testing.T) {
    // Write 1000 keys. Delete 500. Trigger compaction.
    // Only 500 keys remain. Deleted keys return ErrKeyNotFound.
}

func TestLSMEngine_CrashRecovery(t *testing.T) {
    // Write data, trigger a flush. Kill process (os.Exit simulation).
    // Reopen. All committed data present. No corruption.
}

func TestLSMEngine_ConcurrentReadWrite(t *testing.T) {
    // 10 goroutines writing, 10 goroutines reading.
    // Run with -race. No data races.
}

func TestLSMEngine_LargeDataset(t *testing.T) {
    // Write 1,000,000 keys. Verify random reads work.
    // Verify disk usage is bounded (compaction cleaned up old files).
}
```

### Checkpoint
- [ ] `go test ./internal/storage/lsm/... -race` — ALL tests pass, zero data races
- [ ] 100,000 keys survive a close/reopen cycle
- [ ] Compaction runs automatically and keeps disk usage bounded
- [ ] This is a fully functional, durable, sorted key-value store

**Phase B complete. You've built an LSM Tree from scratch.**

---

# Phase C: MVCC — Multi-Version Concurrency Control

Now we add time. Instead of "key → value", every entry becomes "key @ timestamp → value". This enables historical reads, lock-free concurrency, and the foundation for transactions.

---

## Chapter 12: MVCC Key Encoding

### The concept

In CockroachDB, every value is stored with a timestamp. Reading "as of 5 minutes ago" is a first-class operation. Two transactions can write to the same key at different timestamps without conflicting. This is MVCC.

The trick is in the **key encoding**. We encode the timestamp INTO the key itself, so the LSM Tree's natural sorted order gives us version ordering for free.

```
Logical:                   Physical (in LSM engine):
  "user:alice" @ t=100       "user:alice\x00" + encode(100)
  "user:alice" @ t=200       "user:alice\x00" + encode(200)
  "user:alice" @ t=300       "user:alice\x00" + encode(300)
```

**Critical detail: timestamps sort in DESCENDING order.** We encode timestamps using bitwise complement so that the NEWEST version sorts FIRST after the metadata key. This means a simple forward iteration from the metadata key gives you newest-to-oldest versions — exactly what reads need.

```
Actual sort order in the LSM engine:

  "user:alice\x00"                    ← metadata key (no timestamp)
  "user:alice\x00" + encode(300)      ← newest version
  "user:alice\x00" + encode(200)
  "user:alice\x00" + encode(100)      ← oldest version
  "user:bob\x00"                      ← next key's metadata
```

### What you'll build

**File**: `internal/storage/mvcc/key.go`

```go
type MVCCKey struct {
    Key       []byte
    Timestamp hlc.Timestamp // from Chapter 15 — for now, use a simple struct
}
```

For now (before Chapter 15), define a placeholder timestamp:

```go
// Placeholder until HLC is implemented in Chapter 15.
type Timestamp struct {
    WallTime int64  // nanoseconds
    Logical  int32
}
```

**`EncodeMVCCKey(key MVCCKey) []byte`**
- Format: `<raw_key><0x00 separator><^walltime:8><^logical:4>`
- `^walltime` means bitwise complement (`^uint64(walltime)`) — this inverts the sort order
- If `Timestamp` is zero (empty): encode just `<raw_key><0x00>` — this is the metadata key

**`DecodeMVCCKey(encoded []byte) MVCCKey`**
- Find the separator `0x00` (scan from the end — the separator is the last `0x00` before the timestamp bytes)
- Extract raw key, wall time (un-complement), logical time

**`EncodeMVCCMetaKey(key []byte) []byte`**
- Shorthand for `EncodeMVCCKey(MVCCKey{Key: key})` — the unversioned metadata key

### Tests to write first

**File**: `internal/storage/mvcc/key_test.go`

```go
func TestMVCCKeyEncoding_SortOrder(t *testing.T) {
    // Encode: meta key, version@t=300, version@t=200, version@t=100.
    // Sort lexicographically.
    // Verify order: meta, t=300, t=200, t=100 (newest first after meta).
}

func TestMVCCKeyEncoding_DifferentKeys(t *testing.T) {
    // "apple"@t=100 and "banana"@t=200.
    // All "apple" versions sort before all "banana" versions.
}

func TestMVCCKeyEncoding_RoundTrip(t *testing.T) {
    // Encode then decode. All fields match.
}

func TestMVCCKeyEncoding_MetaKey(t *testing.T) {
    // Metadata key (timestamp=0) sorts before any versioned key.
}
```

### Checkpoint
- [ ] Versioned keys sort newest-first within the same raw key
- [ ] Different raw keys are fully separated
- [ ] Metadata key is always first for each raw key

---

## Chapter 13: MVCC Operations

### The concept

With MVCC key encoding, we can now build the operations that the rest of the database uses:

- **MVCCGet(key, timestamp)**: "What is the value of this key as of this timestamp?"
- **MVCCPut(key, timestamp, value, txn?)**: "Write this value at this timestamp."
- **MVCCScan(start, end, timestamp)**: "Give me all keys in this range as of this timestamp."
- **MVCCDelete(key, timestamp, txn?)**: "Mark this key as deleted at this timestamp."

Each operation works by encoding MVCC keys and reading/writing the underlying LSM engine.

### How MVCCGet works, step by step

```
MVCCGet("user:alice", timestamp=250):

1. Read metadata at "user:alice\x00"
   → metadata says: latest version at t=300, no intent

2. Seek to "user:alice\x00" + encode(250)
   → LSM iterator lands at the first key >= this

3. Because timestamps sort descending, the first version with
   timestamp <= 250 is what we want.
   → Iterator finds version at t=200 (since t=300 > 250, it's after our seek point)

4. Read the value at t=200 → return it.
```

### What you'll build

**File**: `internal/storage/mvcc/metadata.go` — the MVCCMetadata struct (see M1 roadmap C.2)

**File**: `internal/storage/mvcc/mvcc.go` — implement `MVCCGet`, `MVCCPut`, `MVCCScan`, `MVCCDelete`

### Tests to write first

**File**: `internal/storage/mvcc/mvcc_test.go`

```go
func TestMVCCGet_SingleVersion(t *testing.T) {
    // Put "a"="hello" at t=100. Get at t=100 → "hello". Get at t=50 → not found.
}

func TestMVCCGet_MultipleVersions(t *testing.T) {
    // Put "a"="v1" at t=100, "a"="v2" at t=200, "a"="v3" at t=300.
    // Get at t=150 → "v1". Get at t=250 → "v2". Get at t=350 → "v3".
}

func TestMVCCScan(t *testing.T) {
    // Put "a"=1 at t=100, "b"=2 at t=100, "c"=3 at t=100.
    // Put "b"=22 at t=200.
    // Scan ["a","d") at t=150 → a=1, b=2, c=3.
    // Scan ["a","d") at t=250 → a=1, b=22, c=3.
}

func TestMVCCDelete(t *testing.T) {
    // Put "a"="hello" at t=100. Delete "a" at t=200.
    // Get at t=150 → "hello". Get at t=250 → not found.
}

func TestMVCCPut_InlineValue(t *testing.T) {
    // Put with timestamp=0 → stored as inline (non-versioned) value.
    // Get with timestamp=0 → returns the inline value.
}
```

### Checkpoint
- [ ] Historical reads return the correct version for any timestamp
- [ ] Deletes are visible at the correct timestamp boundary
- [ ] Scans correctly resolve per-key versions

---

## Chapter 14: Write Intents and Resolution

### The concept

A **write intent** is a provisional MVCC value. It says: "Transaction X wants to write this value, but hasn't committed yet." Other transactions that encounter an intent must decide what to do (wait, push, abort — that's Milestone 2's territory). For now, we implement the storage mechanics:

- Writing an intent: store an MVCC value with a transaction ID attached
- Detecting an intent: `MVCCGet` returns a `WriteIntentError` when it encounters another transaction's intent
- Resolving an intent: on commit, remove the intent marker; on abort, remove the entry entirely

### What you'll build

**File**: `internal/storage/mvcc/intent.go`

**`MVCCResolveWriteIntent(engine, key, txnID, status, commitTimestamp) error`**

### Tests to write first

**File**: `internal/storage/mvcc/intent_test.go`

```go
func TestWriteIntent_DetectedByOtherTxn(t *testing.T) {
    // TxnA writes intent for "a" at t=100.
    // TxnB calls MVCCGet("a", t=200) → WriteIntentError.
}

func TestWriteIntent_VisibleToOwnTxn(t *testing.T) {
    // TxnA writes intent for "a" at t=100.
    // TxnA calls MVCCGet("a", t=100) → returns the value (own intent is readable).
}

func TestWriteIntent_ResolveCommit(t *testing.T) {
    // TxnA writes intent at t=100. Resolve as committed at t=100.
    // Any transaction can now read "a" at t=100 without error.
}

func TestWriteIntent_ResolveAbort(t *testing.T) {
    // TxnA writes intent at t=100. Resolve as aborted.
    // "a" at t=100 → not found (intent was cleaned up).
}

func TestWriteIntent_ResolveCommitWithTimestampPush(t *testing.T) {
    // TxnA writes intent at t=100. Resolve as committed at t=150 (pushed).
    // Get at t=120 → not found. Get at t=150 → returns value.
}
```

### Checkpoint
- [ ] Intents are detected by other transactions
- [ ] Intents are readable by their own transaction
- [ ] Commit resolution makes the value permanent
- [ ] Abort resolution removes the value completely
- [ ] Timestamp push during commit moves the value to the new timestamp

---

# Phase D: Hybrid Logical Clock

## Chapter 15: Hybrid Logical Clock

### The concept

In a distributed system, there is no global clock. Each node has its own wall clock, and clocks drift. The HLC combines a physical clock with a logical counter to provide timestamps that:

1. **Are monotonically increasing** on each node
2. **Track causality** — if event A happened before event B, then `timestamp(A) < timestamp(B)`
3. **Stay close to real time** — unlike pure logical clocks, the physical component is always close to wall clock time

The rules are simple:

**When generating a timestamp (local event or send)**:
```
physical = max(local.physical, wallClock())
if physical == local.physical:
    logical = local.logical + 1
else:
    logical = 0
local = (physical, logical)
```

**When receiving a timestamp from another node**:
```
physical = max(local.physical, remote.physical, wallClock())
if physical == local.physical == remote.physical:
    logical = max(local.logical, remote.logical) + 1
elif physical == local.physical:
    logical = local.logical + 1
elif physical == remote.physical:
    logical = remote.logical + 1
else:
    logical = 0
local = (physical, logical)
```

### What you'll build

**File**: `internal/util/hlc/timestamp.go` — `Timestamp` struct with comparison methods
**File**: `internal/util/hlc/hlc.go` — `Clock` struct with `Now()`, `Update()`, `MaxOffset()`
**File**: `internal/util/hlc/manual_clock.go` — `ManualClock` for testing

### Tests to write first

**File**: `internal/util/hlc/hlc_test.go`

```go
func TestHLC_Monotonic(t *testing.T) {
    // Call Now() 1000 times. Each timestamp > the previous.
}

func TestHLC_LogicalIncrements(t *testing.T) {
    // Use ManualClock frozen at one time. Call Now() 3 times.
    // WallTime is the same for all three. Logical increments: 0, 1, 2.
}

func TestHLC_PhysicalAdvances(t *testing.T) {
    // Use ManualClock. Call Now(). Advance clock. Call Now().
    // Second timestamp has higher WallTime and Logical resets to 0.
}

func TestHLC_UpdateFromRemote(t *testing.T) {
    // Clock A and Clock B, both with ManualClock.
    // A.Now() → tsA. B.Update(tsA). B.Now() → tsB.
    // tsB > tsA (causality preserved).
}

func TestHLC_ClockSkewSimulation(t *testing.T) {
    // Clock A at time 1000. Clock B at time 1500 (500 ahead).
    // A sends to B. B sends back to A.
    // A's clock jumps forward to respect B's timestamp.
}

func TestHLC_Concurrent(t *testing.T) {
    // 100 goroutines calling Now() simultaneously. Run with -race.
}
```

### Checkpoint
- [ ] Timestamps are always monotonically increasing
- [ ] Causality is preserved across simulated nodes
- [ ] No data races under concurrent access
- [ ] `go test ./internal/util/hlc/... -race` — all pass

---

## What You've Built

After completing all 15 chapters, you have:

```
internal/
├── storage/
│   ├── engine.go                    # Engine, Iterator, Batch interfaces
│   └── lsm/
│       ├── entry.go                 # Binary entry encoding + CRC32
│       ├── wal.go + fsync_unix.go   # Durable write-ahead log
│       ├── memtable.go              # Sorted in-memory buffer
│       ├── sstable_writer.go        # Flush sorted data to disk
│       ├── sstable_reader.go        # Binary search on sorted files
│       ├── bloom.go                 # Probabilistic key existence filter
│       ├── iterator.go              # Multi-source merge + tombstone filter
│       ├── metadata.go              # Crash-safe dual-slot metadata
│       ├── compaction.go            # Level-based SSTable merging
│       ├── options.go               # Configurable thresholds
│       └── lsm.go                   # Full LSM engine (implements Engine)
│   └── mvcc/
│       ├── key.go                   # Timestamped key encoding
│       ├── metadata.go              # Per-key version metadata
│       ├── mvcc.go                  # Get, Put, Scan, Delete at timestamps
│       └── intent.go                # Write intent storage + resolution
└── util/
    └── hlc/
        ├── timestamp.go             # Timestamp type + comparison
        ├── hlc.go                   # Hybrid Logical Clock
        └── manual_clock.go          # Controllable clock for tests
```

This is the complete storage foundation that Milestone 2 (Transactions), Milestone 4 (Raft + Ranges), and everything above will build on. Every key-value operation in the entire DucklingDB system flows through these layers.

**Next step**: `docs/tutorials/02-transactions.md` — single-node ACID transactions with write intents, conflict resolution, and SI/SSI isolation levels.
