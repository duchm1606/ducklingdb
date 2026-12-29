# M1 — Storage Foundation: Implementation Roadmap

Step-by-step guide for building DucklingDB's storage engine, MVCC layer, and Hybrid Logical Clock. This is the foundation that every upper layer (transactions, Raft, ranges, SQL) depends on.

We follow the book *"How to Code a Database in 45 Steps with Go"* for the LSM Tree core (Phases A–B), then build MVCC and HLC from scratch on top (Phases C–D).

---

## How to Read This Document

Each step has:
- **Book ref** — which book step to study (`—` means original DucklingDB work)
- **Builds on** — prerequisite steps
- **Files** — what to create in `internal/`
- **Adapt vs. Original** — whether we follow the book or write from scratch
- **Verify** — how to prove the step works before moving on

> **Convention**: We do NOT copy the book code verbatim. We study the approach, understand the data structures, then write our own implementation following DucklingDB's package layout and coding conventions (see `docs/SCOPE.md` § Coding Conventions).

---

## Package Layout (target state after M1)

```
internal/
├── storage/
│   ├── engine.go              # Engine interface (Phase A.1)
│   ├── lsm/
│   │   ├── memtable.go        # MemTable — in-memory sorted buffer (Phase A.3)
│   │   ├── wal.go             # Write-Ahead Log (Phase A.2)
│   │   ├── entry.go           # WAL entry encoding (Phase A.2)
│   │   ├── sstable.go         # SSTable format, writer, reader (Phase B.3–B.4)
│   │   ├── bloom.go           # Bloom filter (Phase B.5)
│   │   ├── block.go           # Block format, compression, prefix compression (Phase B.6)
│   │   ├── iterator.go        # Iterators: merged, filtered (Phase B.2)
│   │   ├── compaction.go      # Level-based compaction (Phase B.8)
│   │   ├── metadata.go        # Crash-safe metadata store (Phase B.7)
│   │   ├── lsm.go             # LSM engine (implements Engine) (Phase B.9)
│   │   └── lsm_test.go
│   └── mvcc/
│       ├── key.go             # MVCC key encoding (Phase C.1)
│       ├── metadata.go        # MVCCMetadata (Phase C.2)
│       ├── mvcc.go            # MVCCGet, MVCCPut, MVCCScan, MVCCDelete (Phase C.3–C.5)
│       ├── intent.go          # Write intents + resolution (Phase C.6)
│       ├── gc.go              # MVCC garbage collection during compaction (Phase C.7)
│       └── mvcc_test.go
└── util/
    └── hlc/
        ├── hlc.go             # Hybrid Logical Clock (Phase D.1)
        ├── timestamp.go       # Timestamp type + comparison (Phase D.1)
        └── hlc_test.go
```

---

## Phase A: KV Fundamentals + Write-Ahead Log

**Goal**: A durable key-value store that survives crashes. Writes go to a WAL first, then into an in-memory sorted structure.

**Estimated effort**: 1.5–2 weeks

---

### A.1 — Engine Interface

| | |
|---|---|
| **Book ref** | — (original) |
| **Builds on** | Nothing — this is step zero |
| **SCOPE.md** | M1.1 |

Define the abstract `Engine` interface that all upper layers depend on. This is the contract — the LSM tree, MVCC, and any future storage backend all implement or wrap this interface.

```go
type Engine interface {
    Get(key []byte) ([]byte, error)
    Put(key, value []byte) error
    Delete(key []byte) error
    NewIterator() Iterator
    NewBatch() Batch
    Close() error
}

type Iterator interface {
    Seek(key []byte) bool
    Next() bool
    Prev() bool
    Valid() bool
    Key() []byte
    Value() []byte
    Close()
}

type Batch interface {
    Put(key, value []byte)
    Delete(key []byte)
    Commit() error
}
```

**Files**: `internal/storage/engine.go`
**Adapt vs. Original**: Original. The book does not define an abstract interface — it builds a concrete `KV` struct. We add the interface so MVCC can depend on the contract, not the implementation.
**Verify**: Compiles. Interface is importable from other packages.

---

### A.2 — WAL Entry Encoding

| | |
|---|---|
| **Book ref** | Steps 0102 → 0104 |
| **Builds on** | A.1 |
| **SCOPE.md** | M1.3 (WAL) |

Build the `Entry` type — the atomic unit written to the WAL. Each entry is a binary-encoded record with a checksum for corruption detection.

**What the book teaches (0102–0104)**:
- `Entry` struct: key length, value length, key, value, deleted flag
- Binary encoding/decoding of entries
- CRC32 checksum appended to each entry
- `createFileSync()` for durable file creation (directory fsync on Unix)

**What we build**:
- `Entry` with fields: `Key []byte`, `Value []byte`, `Op uint8` (OpPut, OpDelete)
- `Encode() → []byte` and `Decode(reader) → Entry, error`
- CRC32 checksum per entry (detect corruption on read)

**Files**: `internal/storage/lsm/entry.go`, `internal/storage/lsm/entry_test.go`
**Adapt**: Follow the book's encoding layout and checksum approach. Change field names and Op enum to match our conventions.
**Verify**: Round-trip test — encode 1000 random entries, decode them, verify exact match. Corrupt a byte in encoded data, verify checksum detects it.

---

### A.3 — Write-Ahead Log

| | |
|---|---|
| **Book ref** | Steps 0103 → 0105 |
| **Builds on** | A.2 |
| **SCOPE.md** | M1.3 (WAL) |

The WAL is an append-only file that durably records every write before it touches the MemTable. On crash, replay the WAL to recover.

**What the book teaches (0103–0105)**:
- `Log` struct wrapping a file pointer
- `Write(entry)` — append entry + fsync
- `Read() → []Entry` — read all entries, treating `io.ErrUnexpectedEOF` and bad checksums as end-of-file (crash recovery: discard the partial tail)
- Fsync after every write for durability

**What we build**:
- `WAL` struct: file path, file handle, sync mode
- `Append(entry Entry) error` — write + fsync
- `ReadAll() ([]Entry, error)` — replay full log, truncate at first corrupted entry
- `Close() error` — close file handle
- `Remove() error` — delete the WAL file (called after MemTable flush to SSTable)

**Files**: `internal/storage/lsm/wal.go`, `internal/storage/lsm/wal_test.go`
**Adapt**: Follow the book's crash recovery strategy (truncate at corruption). Add platform-specific fsync (book's `os_unix.go` pattern).
**Verify**:
- Write 100 entries, close, reopen, `ReadAll()` returns all 100
- Write 100 entries, truncate the file by 5 bytes (simulate crash), `ReadAll()` returns 99 intact entries
- Write 100 entries, flip a bit in entry #50, `ReadAll()` returns 49 intact entries (stops at first bad checksum)

---

### A.4 — MemTable (In-Memory Sorted Buffer)

| | |
|---|---|
| **Book ref** | Steps 0401 → 0402 (ordered iteration semantics) and 0603 (SortedArray extraction as semantic reference) |
| **Builds on** | A.1 |
| **SCOPE.md** | M1.2 |

The MemTable is an in-memory sorted data structure that accepts all incoming writes. When it reaches a size threshold, it becomes immutable and is flushed to an SSTable.

**What the book teaches**:
- 0401: Replaces `map` with an ordered in-memory structure
- 0402: `KVIterator` with `Seek()`, `Next()`, `Prev()`
- 0603: Extracts `SortedArray` as a clean type implementing ordered lookup + iteration semantics

**What we build**:
- `MemTable` struct backed by a skip list
- `Put(key, value []byte)` — insert or update
- `Delete(key []byte)` — insert a tombstone marker
- `Get(key []byte) → ([]byte, bool, bool)` — point lookup, returns (value, found, tombstone)
- `NewIterator() → Iterator` — ordered iteration with `Seek`, `Next`, `Prev`
- `Size() int` — approximate byte size of all entries (for flush threshold)
- `Freeze()` — mark as immutable (no more writes)

**Files**: `internal/storage/lsm/memtable.go`, `internal/storage/lsm/memtable_test.go`
**Adapt**: The book's `SortedArray` (0603) is the closest semantic reference, but DucklingDB uses a skip list instead of a sorted array. Keep the same ordered-iteration and tombstone semantics while implementing top-down skip-list search and insertion.
**Verify**:
- Insert 1000 keys in random order, iterate in order, verify sorted
- Delete a key, verify `Get()` returns not-found but iterator shows tombstone
- `Size()` grows with inserts, stays stable after deletes (tombstone has size)

---

### A.5 — Basic KV Engine (MemTable + WAL)

| | |
|---|---|
| **Book ref** | Step 0103 (KV with log) |
| **Builds on** | A.1, A.2, A.3, A.4 |
| **SCOPE.md** | M1.1, M1.2, M1.3, M1.10 |

Wire together the MemTable and WAL into a working KV engine. Every write goes to WAL first, then MemTable. On open, replay the WAL to reconstruct the MemTable.

**What we build**:
- `BasicKV` struct implementing `Engine`: wraps a `WAL` + `MemTable`
- `Open(path string) → Engine` — if WAL exists, replay it into MemTable
- `Put(key, value)` — append to WAL, then insert into MemTable
- `Delete(key)` — append delete entry to WAL, then insert tombstone into MemTable
- `Get(key)` — read from MemTable only (everything is in memory at this stage)
- `NewBatch()` — groups multiple ops into a single WAL write + MemTable insertion
- `Close()` — fsync WAL, close file handles

**Files**: `internal/storage/lsm/basic_kv.go`, `internal/storage/lsm/basic_kv_test.go`
**Adapt**: Follow book step 0103 structure. Our version uses the `Engine` interface.
**Verify**:
- Put 1000 keys, close, reopen → all 1000 keys readable
- Put key, delete key, close, reopen → key is not found
- Batch of 10 puts → single WAL fsync (not 10)
- `go test ./internal/storage/lsm/...` — all pass

---

## Phase B: SSTable + Multi-Level LSM + Compaction

**Goal**: Writes that exceed the MemTable threshold are flushed to immutable, sorted files on disk (SSTables). Multiple SSTables are organized into levels and merged via compaction.

**Estimated effort**: 2.5–3 weeks

---

### B.1 — Sorted KV Interface

| | |
|---|---|
| **Book ref** | Step 0601 |
| **Builds on** | A.4 |
| **SCOPE.md** | M1.1 |

Define the interface that both MemTable and SSTable implement, enabling the merge iterator to treat them uniformly.

**What the book teaches (0601)**:
- `SortedKV` interface: `EstimatedSize()`, `Iter()`, `Seek()`
- `SortedKVIter` interface: `Valid()`, `Key()`, `Val()`, `Deleted()`, `Next()`, `Prev()`

**What we build**:
- `SortedReader` interface: `NewIterator() SortedIterator`, `EstimatedSize() int`
- `SortedIterator` interface: extends our base `Iterator` with `Deleted() bool`
- Ensure `MemTable` already satisfies `SortedReader`

**Files**: `internal/storage/lsm/sorted.go`
**Adapt**: Follow book's interface design. Rename to our conventions.
**Verify**: `MemTable` compiles as a `SortedReader`. Interface is importable.

---

### B.2 — Merge Iterator

| | |
|---|---|
| **Book ref** | Step 0604 |
| **Builds on** | B.1 |
| **SCOPE.md** | M1.9 |

The merge iterator combines multiple sorted sources (MemTable + SSTables) into a single sorted stream. Lower-indexed sources (newer data) take priority for duplicate keys. Tombstones are surfaced so upper layers can skip deleted keys.

**What the book teaches (0604)**:
- `MergedSortedKV` — multi-way merge of `[]SortedKV`
- Priority: source[0] wins over source[1] for the same key
- Supports both `Next()` and `Prev()`

**What we build**:
- `MergeIterator` struct: holds `[]SortedIterator`, merges them in sorted order
- On `Seek(key)`: seek all sub-iterators, position at the smallest key ≥ target
- On `Next()`: advance the current winner, re-pick the smallest
- Duplicate key resolution: newest source wins (lowest index)
- `DeletedFilterIterator` — wraps a `MergeIterator`, skips tombstones

**Files**: `internal/storage/lsm/iterator.go`, `internal/storage/lsm/iterator_test.go`
**Adapt**: Follow the book's merge logic. Add `DeletedFilterIterator` as a separate wrapper (book does this in `filterDeleted` at the KV level).
**Verify**:
- Merge two sources with overlapping keys → newest source wins
- Merge three sources, one has a tombstone → `DeletedFilterIterator` skips the deleted key
- Forward + backward iteration produces consistent results

---

### B.3 — SSTable Writer

| | |
|---|---|
| **Book ref** | Step 0601 |
| **Builds on** | A.2 (entry encoding), B.1 |
| **SCOPE.md** | M1.4, M1.5 |

Flush an immutable MemTable to a sorted, immutable file on disk.

**What the book teaches (0601)**:
- `SortedFile` format: `[nkeys:8][offsets:8*n][records: klen:4 + vlen:4 + key + val]`
- `CreateFromSorted(path, SortedKV)` — writes the entire file

**What we build**:
- `SSTableWriter` struct
- `WriteFromIterator(path string, iter SortedIterator) error` — writes a complete SSTable from any sorted source
- File format: header → data records → offset index → footer
- Each record: `[klen:4][vlen:4][deleted:1][key][value]`
- Offset index: array of `int64` offsets pointing to each record
- Footer: record count, index offset, checksum

**Files**: `internal/storage/lsm/sstable.go` (writer portion)
**Adapt**: Follow the book's flat-record format for simplicity. We add the `deleted` flag per record (book handles this in 0603).
**Verify**:
- Write 1000 sorted key-value pairs to an SSTable file → file exists on disk, size is reasonable
- Write an empty SSTable → valid file with 0 records

---

### B.4 — SSTable Reader

| | |
|---|---|
| **Book ref** | Step 0602 |
| **Builds on** | B.3 |
| **SCOPE.md** | M1.4, M1.6 |

Open an SSTable file and support point lookups (via binary search on the index) and range iteration.

**What the book teaches (0602)**:
- `SortedFile.Open()` — reads the offset index into memory
- `SortedFile.Seek(key)` — binary search on offsets, read the record at the found position
- `SortedFileIter` — sequential forward/backward iteration from a seek position

**What we build**:
- `SSTable` struct: file path, file handle, in-memory offset index
- `Open(path string) → (*SSTable, error)` — read footer + offset index into memory
- `Get(key []byte) → ([]byte, bool, error)` — binary search on index, read record
- `NewIterator() → SortedIterator` — implements `SortedReader`
- `Seek(key)` — binary search, position iterator
- `Close()` — release file handle

**Files**: `internal/storage/lsm/sstable.go` (reader portion), `internal/storage/lsm/sstable_test.go`
**Adapt**: Follow the book's binary search approach.
**Verify**:
- Write 10,000 keys via `SSTableWriter`, open via `SSTable.Open()`, `Get()` every key → all found
- `Get()` a key that doesn't exist → not found
- `Seek()` to middle of file, iterate forward → keys are in order
- `Seek()` past the last key → iterator is invalid

---

### B.5 — Bloom Filters

| | |
|---|---|
| **Book ref** | — (book does not implement bloom filters) |
| **Builds on** | B.3, B.4 |
| **SCOPE.md** | M1.7 |

Avoid unnecessary disk reads on `Get()` for keys that don't exist in an SSTable.

**What we build**:
- `BloomFilter` struct: bit array + k hash functions
- `Add(key []byte)` — set bits
- `MayContain(key []byte) bool` — test bits (false positives possible, false negatives impossible)
- Integrate into `SSTableWriter`: build a bloom filter as records are written, serialize it into the SSTable footer
- Integrate into `SSTable.Get()`: check bloom filter before reading data — if `MayContain` returns false, skip the SSTable entirely

**Files**: `internal/storage/lsm/bloom.go`, `internal/storage/lsm/bloom_test.go`
**Adapt**: Original. Standard bloom filter algorithm with murmur hash.
**Verify**:
- Add 10,000 keys, test all 10,000 → all return `MayContain = true`
- Test 10,000 keys that were NOT added → false positive rate < 2%
- SSTable `Get()` for a missing key with bloom filter → no data block reads (track read count)

---

### B.6 — Block Format, Compression, and Prefix Compression

| | |
|---|---|
| **Book ref** | — (book uses flat records, no blocks) |
| **Builds on** | B.3, B.4 |
| **SCOPE.md** | M1.11, M1.12 |

Replace the flat-record SSTable format with a block-based format. Each block holds multiple key-value pairs and can be independently compressed. Prefix compression reduces key storage within a block.

**What we build**:
- `Block` struct: a chunk of sorted key-value pairs (target ~4KB per block)
- `BlockWriter`: accumulates key-value pairs, emits a block when size threshold is reached
- `BlockReader`: decodes a block, supports iteration within it
- **Prefix compression**: within a block, store the shared prefix length + suffix for each key after the first. Restart points every N keys (full key stored) for random access.
- **Compression**: compress each block using Snappy (or `compress/flate` from stdlib). Decompress on read.
- Update `SSTableWriter`/`SSTable` to use block-based format:
  - Data section: sequence of compressed blocks
  - Index section: maps `last_key_in_block → block_offset` for binary search
  - Footer: bloom filter + index offset + metadata

**Files**: `internal/storage/lsm/block.go`, `internal/storage/lsm/block_test.go`, update `sstable.go`
**Adapt**: Original. Inspired by LevelDB/Pebble block format.
**Verify**:
- Write + read 10,000 keys via block-based SSTable → all keys correct
- Block compression reduces file size by >30% for typical key-value data
- Prefix compression reduces key storage by >50% for keys with shared prefixes (e.g., `/table/42/row/1`, `/table/42/row/2`)

> **Note**: This step is an enhancement. If it slows down M1 delivery, we can defer B.6 and keep the flat-record format from B.3/B.4. The Engine interface makes this a non-breaking swap.

---

### B.7 — Crash-Safe Metadata Store

| | |
|---|---|
| **Book ref** | Step 0701 |
| **Builds on** | B.3, B.4 |
| **SCOPE.md** | M1.8 (compaction — metadata is a prerequisite) |

Track which SSTable files exist and which levels they belong to. Must survive crashes — if we crash mid-compaction, we need to know which SSTables are valid.

**What the book teaches (0701)**:
- `KVMetaStore` with **dual-slot** metadata (`meta0`, `meta1`)
- Each slot: JSON-encoded `KVMetaData` { Version, SSTables[] } + CRC32 checksum
- On write: write to the slot with the older version, increment version
- On read: read both slots, pick the one with the higher valid version
- Crash-safe: at most one slot is partially written at any time

**What we build**:
- `MetaStore` struct: directory path, two slot files
- `MetaData` struct: `Version uint64`, `Levels [][]string` (SSTable filenames per level)
- `Save(meta MetaData) error` — write to the older slot, fsync
- `Load() (MetaData, error)` — read both slots, return the newer valid one
- Integrate with the LSM engine: on flush or compaction, update metadata atomically

**Files**: `internal/storage/lsm/metadata.go`, `internal/storage/lsm/metadata_test.go`
**Adapt**: Follow the book's dual-slot approach. Change `SSTables []string` to `Levels [][]string` to support multi-level organization from the start.
**Verify**:
- Save metadata, load it → matches
- Save, corrupt one slot, load → returns the other valid slot
- Save twice rapidly (simulating crash between writes) → at least one slot is always valid

---

### B.8 — Level-Based Compaction

| | |
|---|---|
| **Book ref** | Steps 0702 → 0703 → 0704 |
| **Builds on** | B.2, B.3, B.4, B.7 |
| **SCOPE.md** | M1.8 |

SSTables are organized into levels. L0 receives flushed MemTables (may have overlapping key ranges). L1+ have non-overlapping key ranges within each level. Compaction merges SSTables down the levels.

**What the book teaches**:
- 0702: Metadata stores a list of SSTables. KV.main becomes `[]SortedFile`.
- 0703: `KVOptions` with `LogThreshold` and `GrowthFactor`. `compactLog()` flushes MemTable to a new SSTable at L0. `compactSSTable()` merges two adjacent levels using the merge iterator. `shouldMerge()` uses growth factor (e.g., if L0 total size > L1 total size × 0.5, merge L0 into L1).
- 0704: `NoDeletedSortedKV` — when compacting into the bottom-most level, strip tombstones (no lower level needs them).

**What we build**:
- `Compactor` struct: references the metadata store and SSTable directory
- `FlushMemTable(mem *MemTable) error` — write MemTable to a new L0 SSTable, update metadata, remove old WAL
- `MaybeTriggerCompaction() error` — check growth factor per level, compact if threshold exceeded
- `CompactLevel(fromLevel, toLevel int) error` — merge all SSTables at `fromLevel` with overlapping SSTables at `toLevel`, write new SSTables, update metadata, delete old files
- Tombstone stripping at the bottom level (book's `NoDeletedSortedKV` pattern)
- Atomic metadata updates: new SSTables are written first, then metadata is updated, then old SSTables are deleted. Crash at any point leaves the system in a valid state.

**Files**: `internal/storage/lsm/compaction.go`, `internal/storage/lsm/compaction_test.go`
**Adapt**: Follow the book's growth-factor compaction strategy. Restructure into a `Compactor` type instead of inline methods on KV.
**Verify**:
- Flush 10 MemTables → 10 L0 SSTables exist
- Trigger compaction → L0 SSTables merge into L1, L0 is empty, L1 has non-overlapping SSTables
- Write duplicate keys across flushes → after compaction, only the newest version remains
- Delete a key, compact all levels → tombstone is stripped at the bottom level, key is fully gone
- Simulate crash mid-compaction (kill process between SSTable write and metadata update) → on restart, metadata points to the old valid SSTables

---

### B.9 — Full LSM Engine

| | |
|---|---|
| **Book ref** | Steps 0605, 0703 (combined) |
| **Builds on** | A.1–A.5, B.1–B.8 |
| **SCOPE.md** | M1.1–M1.4, M1.8, M1.9, M1.10, M1.11, M1.12 |

Wire everything together into the complete LSM engine implementing the `Engine` interface.

**What we build**:
- `LSMEngine` struct implementing `Engine`
  - Active `MemTable` + `WAL`
  - Immutable MemTable queue (being flushed)
  - Multi-level SSTable structure via `MetaStore`
  - `Compactor` for background compaction
- **Write path**: WAL append → MemTable insert → if MemTable exceeds threshold: freeze it, create new MemTable + WAL, schedule background flush
- **Read path**: merge iterator over (active MemTable → immutable MemTables → L0 SSTables → L1 SSTables → ...) with tombstone filtering
- **Open**: read metadata → open all SSTables → replay WAL into MemTable
- **Close**: flush active MemTable, close all file handles
- `LSMOptions`: `DirPath`, `MemTableThreshold` (default 4MB), `L0CompactionThreshold`, `LevelGrowthFactor` (default 10)

**Files**: `internal/storage/lsm/lsm.go`, `internal/storage/lsm/lsm_test.go`
**Adapt**: Book's step 0605 (two-level KV) and 0703 (multi-level) provide the structure. We build a cleaner version with the `Engine` interface and configurable options.
**Verify**:
- **Correctness**: Put 100,000 random keys, read all back → all match
- **Durability**: Put 10,000 keys, kill process (os.Exit), reopen → all committed keys present
- **Compaction**: Put enough data to trigger multiple flushes and compactions → all data readable, disk usage is bounded
- **Tombstones**: Put 1000 keys, delete 500, compact → only 500 keys remain, deleted keys return not-found
- **Concurrency**: 10 goroutines writing simultaneously → no data races (run with `-race`)
- `go test ./internal/storage/lsm/... -race -count=1` — all pass

---

## Phase C: MVCC Layer

**Goal**: Layer Multi-Version Concurrency Control on top of the LSM engine. Every value is stored with an HLC timestamp, enabling historical reads and lock-free concurrency.

**Estimated effort**: 1.5–2 weeks

> **Note**: The book's transaction system (section 08) uses optimistic snapshot isolation with conflict detection — a different approach from CockroachDB's MVCC. Phase C is entirely original DucklingDB work, following CockroachDB's design from `docs/proposal.md`.

---

### C.1 — MVCC Key Encoding

| | |
|---|---|
| **Book ref** | — (original, follows CockroachDB design) |
| **Builds on** | B.9 (LSM engine) |
| **SCOPE.md** | M1.13 |

Encode MVCC keys so that multiple versions of the same key sort correctly in the LSM engine.

**What we build**:
- `MVCCKey` struct: `Key []byte`, `Timestamp hlc.Timestamp`
- `Encode(key MVCCKey) → []byte` — format: `<raw_key><0x00><walltime:8><logical:4>`
  - Wall time: 8 bytes, **big-endian descending** (bitwise complement) so newest sorts first
  - Logical: 4 bytes, big-endian descending
  - `0x00` separator between raw key and timestamp (allows prefix iteration)
- `Decode(encoded []byte) → MVCCKey`
- `EncodeMeta(key []byte) → []byte` — the unversioned metadata key: `<raw_key><0x00>` with no timestamp (sorts before all versioned keys for the same raw key)
- Ordering guarantee: for the same raw key, `metadata < newest_version < ... < oldest_version`

**Files**: `internal/storage/mvcc/key.go`, `internal/storage/mvcc/key_test.go`
**Adapt**: Original. Follows CockroachDB's MVCC key encoding described in `docs/roadmap.md` § 2.1.
**Verify**:
- Encode 10 versions of "userA" at different timestamps, sort them → metadata first, then newest-to-oldest
- Encode keys for "userA" and "userB" → all "userA" versions sort before all "userB" versions
- Round-trip: encode → decode → encode → identical bytes

---

### C.2 — MVCCMetadata

| | |
|---|---|
| **Book ref** | — |
| **Builds on** | C.1 |
| **SCOPE.md** | M1.14 |

Each raw key has a metadata entry that tracks its latest state — most recent timestamp, and optionally a transaction pointer if there's an outstanding write intent.

**What we build**:
- `MVCCMetadata` struct:
  - `Timestamp hlc.Timestamp` — latest version's timestamp
  - `Deleted bool` — true if the latest version is a tombstone
  - `TxnID *uuid.UUID` — non-nil if the latest version is an uncommitted intent
  - `TxnTimestamp hlc.Timestamp` — the intent's timestamp (may differ from metadata timestamp during pushes)
  - `KeyBytes int64`, `ValBytes int64` — size tracking for stats
- `Encode() → []byte` and `Decode(data []byte) → MVCCMetadata`
- Metadata is stored at the unversioned key (`EncodeMeta(key)`) as the value in the LSM engine

**Files**: `internal/storage/mvcc/metadata.go`, `internal/storage/mvcc/metadata_test.go`
**Adapt**: Original. Structure mirrors CockroachDB's `MVCCMetadata` protobuf.
**Verify**: Round-trip encode/decode with and without TxnID.

---

### C.3 — MVCCGet

| | |
|---|---|
| **Book ref** | — |
| **Builds on** | C.1, C.2, B.9 |
| **SCOPE.md** | M1.15 |

Read the most recent value for a key at or before a given timestamp.

**What we build**:
- `MVCCGet(engine Engine, key []byte, timestamp hlc.Timestamp, opts ReadOptions) → ([]byte, error)`
- Algorithm:
  1. Read metadata at `EncodeMeta(key)`. If not found → key doesn't exist.
  2. If metadata has an intent (TxnID != nil):
     - If it's our own transaction → read the intent value
     - If it's another transaction → return `WriteIntentError` (caller handles conflict)
  3. Seek to `Encode(key, timestamp)`. The first version found has timestamp ≤ our read timestamp (due to descending sort).
  4. If the version is a tombstone → return not-found.
  5. Return the value.
- `ReadOptions`: `TxnID *uuid.UUID` (our transaction, if any), `Inconsistent bool` (skip intent checks)

**Files**: `internal/storage/mvcc/mvcc.go` (MVCCGet portion), `internal/storage/mvcc/mvcc_test.go`
**Adapt**: Original.
**Verify**:
- Write 3 versions at t=1, t=2, t=3. `MVCCGet(t=2)` → returns version 2.
- `MVCCGet(t=0)` → not found (no version at or before t=0)
- Write intent from txnA. `MVCCGet` from txnB → returns `WriteIntentError`
- Write intent from txnA. `MVCCGet` from txnA → returns the intent value

---

### C.4 — MVCCPut

| | |
|---|---|
| **Book ref** | — |
| **Builds on** | C.1, C.2, C.3 |
| **SCOPE.md** | M1.16 |

Write a new timestamped version of a key. If a transaction is provided, write as an intent.

**What we build**:
- `MVCCPut(engine Engine, key []byte, timestamp hlc.Timestamp, value []byte, txn *Transaction) error`
- Algorithm:
  1. Read metadata. If an intent exists from a different transaction → return `WriteIntentError`.
  2. If this is a transactional write: update metadata with TxnID + timestamp, write the value at `Encode(key, timestamp)` with an intent marker.
  3. If this is a non-transactional write: update metadata with new timestamp, write the value.
- Non-transactional: used for inline values (M1.20)

**Files**: `internal/storage/mvcc/mvcc.go` (MVCCPut portion)
**Adapt**: Original.
**Verify**:
- Put at t=1, put at t=2, get at t=2 → returns v2. Get at t=1 → returns v1.
- Two transactions put to the same key → second returns `WriteIntentError`
- Non-transactional put with timestamp=0 → stored as inline value

---

### C.5 — MVCCScan and MVCCDelete

| | |
|---|---|
| **Book ref** | — |
| **Builds on** | C.3, C.4 |
| **SCOPE.md** | M1.17, M1.18 |

**MVCCScan**: Range scan `[start, end)` returning all key-value pairs as of a given timestamp.
**MVCCDelete**: Write a deletion tombstone.

**What we build**:
- `MVCCScan(engine, start, end, timestamp, opts) → ([]KeyValue, error)` — uses the engine iterator, applies the same version-resolution logic as `MVCCGet` per key
- `MVCCDelete(engine, key, timestamp, txn) error` — calls `MVCCPut` with a tombstone value (nil/empty + deleted flag in metadata)

**Files**: `internal/storage/mvcc/mvcc.go` (scan + delete portions)
**Adapt**: Original.
**Verify**:
- Insert keys a, b, c, d, e. Scan [b, d) → returns b, c
- Delete c at t=5. Scan at t=4 → returns b, c. Scan at t=6 → returns b only
- Scan encounters an intent → returns `WriteIntentError` for that key

---

### C.6 — Write Intent Resolution

| | |
|---|---|
| **Book ref** | — |
| **Builds on** | C.2, C.3, C.4 |
| **SCOPE.md** | M1.19 |

Resolve a write intent after its transaction commits or aborts.

**What we build**:
- `MVCCResolveWriteIntent(engine, key, txnID, status, commitTimestamp) error`
- On **commit**: remove the intent marker from metadata (clear TxnID), update the metadata timestamp to the final commit timestamp. If commit timestamp differs from the intent's original timestamp, rewrite the versioned entry at the new timestamp.
- On **abort**: delete the intent's versioned entry and revert metadata to the previous version (or delete metadata if no previous version exists).

**Files**: `internal/storage/mvcc/intent.go`, `internal/storage/mvcc/intent_test.go`
**Adapt**: Original.
**Verify**:
- Write intent at t=5 from txnA. Resolve as committed at t=5. `MVCCGet(t=5)` → returns value, no intent error.
- Write intent at t=5 from txnA. Resolve as committed at t=7 (timestamp pushed). `MVCCGet(t=6)` → not found. `MVCCGet(t=7)` → returns value.
- Write intent, resolve as aborted. `MVCCGet` → not found (intent cleaned up).

---

### C.7 — Inline Values and MVCC Garbage Collection

| | |
|---|---|
| **Book ref** | — |
| **Builds on** | C.4, B.8 |
| **SCOPE.md** | M1.20, M1.21 |

**Inline values**: Non-versioned values stored at timestamp=0. Used for transaction records, range descriptors, and system metadata that don't need multi-version history.

**MVCC GC**: During LSM compaction, discard MVCC versions older than a configurable threshold.

**What we build**:
- Inline values: `MVCCPut` with `timestamp=0` skips versioning — stores directly at the metadata key. `MVCCGet` with `timestamp=0` reads the inline value.
- GC hook: a callback passed to the `Compactor` that inspects each key during compaction:
  - If the key is an MVCC versioned entry with timestamp < GC threshold AND it's not the latest version → drop it
  - If the key is a tombstone with timestamp < GC threshold AND no newer version exists → drop it
  - All other keys are preserved

**Files**: `internal/storage/mvcc/gc.go`, `internal/storage/mvcc/gc_test.go`, update `internal/storage/mvcc/mvcc.go` for inline values
**Adapt**: Original. GC-during-compaction pattern inspired by CockroachDB/Pebble.
**Verify**:
- Write inline value, read at timestamp=0 → returns value
- Write 10 versions of a key. Set GC threshold to version 5's timestamp. Compact. → versions 1–4 are gone, versions 5–10 remain
- Delete key at t=10, GC threshold=t=15 → tombstone and all old versions are fully removed

---

## Phase D: Hybrid Logical Clock

**Goal**: Provide causally consistent timestamps across distributed nodes without perfectly synchronized clocks.

**Estimated effort**: 3–5 days

---

### D.1 — Timestamp Type and HLC

| | |
|---|---|
| **Book ref** | — (original, follows CockroachDB's `internal/util/hlc`) |
| **Builds on** | Nothing (standalone utility) |
| **SCOPE.md** | M1.22, M1.23 |

**What we build**:
- `Timestamp` struct: `WallTime int64` (nanoseconds), `Logical int32`
- Comparison: `Less(other)`, `Equal(other)`, `LessEq(other)`
- `IsEmpty() bool` — zero value check
- `Clock` struct:
  - `maxOffset time.Duration` — max allowed clock skew between nodes
  - `Now() Timestamp` — `WallTime = max(lastPhysical, wallClock)`, increment logical if wall time didn't change
  - `Update(remoteTimestamp Timestamp)` — on receiving a message: `ts = max(local, remote)`, increment logical. This ensures causality.
  - `MaxOffset() time.Duration` — returns the configured max offset
- Thread-safe: `Clock` uses `sync.Mutex` for the timestamp, `atomic.Int64` for `lastPhysicalTime`

**Files**: `internal/util/hlc/timestamp.go`, `internal/util/hlc/hlc.go`, `internal/util/hlc/hlc_test.go`
**Adapt**: Original. Closely follows CockroachDB's `internal/util/hlc/hlc.go` structure.
**Verify**:
- `Now()` always returns a timestamp ≥ the previous `Now()` (monotonic)
- Two calls to `Now()` within the same nanosecond → same WallTime, incremented Logical
- `Update(remote)` where remote is ahead → local clock jumps forward
- `Update(remote)` where remote is behind → local clock stays, logical increments
- Concurrent goroutines calling `Now()` → no data races (`-race` flag)

---

### D.2 — Clock Skew Simulation

| | |
|---|---|
| **Book ref** | — |
| **Builds on** | D.1 |
| **SCOPE.md** | M1.24 |

Allow injecting artificial wall-clock offsets for testing distributed scenarios on a single machine.

**What we build**:
- `ManualClock` struct: a controllable wall clock for tests
  - `Set(nanos int64)` — set the clock to an exact value
  - `Increment(delta int64)` — advance by delta nanoseconds
  - `Now() int64` — returns the current manual time
- `Clock` accepts a `WallClock` interface: `Now() int64`
  - Production: wraps `time.Now().UnixNano()`
  - Testing: uses `ManualClock`
- Simulate skew: create two `Clock` instances with `ManualClock`s offset by N milliseconds. Exchange timestamps between them. Verify causality still holds despite the offset.

**Files**: `internal/util/hlc/hlc.go` (WallClock interface), `internal/util/hlc/manual_clock.go`, `internal/util/hlc/hlc_test.go`
**Adapt**: Original. Mirrors CockroachDB's `ManualClock` test helper.
**Verify**:
- Two clocks with 250ms skew: clock A sends to clock B → B's next timestamp is ≥ A's sent timestamp
- Clock jumps backward by 100ms → `Now()` still returns a timestamp ≥ the previous one (monotonicity preserved via HLC rule)
- Clock jumps forward by 500ms → detected (logged), clock advances

---

## Summary

| Phase | Steps | Effort | What You Have When Done |
|-------|-------|--------|------------------------|
| **A** | A.1–A.5 | 1.5–2 weeks | A durable KV store: WAL + MemTable, survives crashes |
| **B** | B.1–B.9 | 2.5–3 weeks | A full LSM Tree: MemTable → WAL → SSTables → multi-level compaction, bloom filters, block compression |
| **C** | C.1–C.7 | 1.5–2 weeks | MVCC layer: timestamped versions, historical reads, write intents, intent resolution, GC during compaction |
| **D** | D.1–D.2 | 3–5 days | HLC: causally consistent timestamps, clock skew simulation |
| **Total** | **22 steps** | **5–7 weeks** | Complete storage foundation — ready for M2 (Transactions) |

### Step Dependency Graph

```
A.1 (Engine interface)
 ├── A.2 (Entry encoding)
 │    └── A.3 (WAL)
 ├── A.4 (MemTable)
 │    └── B.1 (SortedReader interface)
 │         ├── B.2 (Merge iterator)
 │         ├── B.3 (SSTable writer)
 │         │    └── B.4 (SSTable reader)
 │         │         ├── B.5 (Bloom filters)
 │         │         └── B.6 (Blocks + compression) [deferrable]
 │         └── B.7 (Metadata store)
 └── A.5 (Basic KV = WAL + MemTable)
      └── B.8 (Compaction) ← B.2, B.3, B.4, B.7
           └── B.9 (Full LSM engine)
                └── C.1 (MVCC key encoding)
                     └── C.2 (MVCCMetadata)
                          ├── C.3 (MVCCGet)
                          ├── C.4 (MVCCPut)
                          │    └── C.5 (MVCCScan + MVCCDelete)
                          └── C.6 (Intent resolution)
                               └── C.7 (Inline values + GC)

D.1 (HLC) ──── independent, can be built in parallel with any phase
 └── D.2 (Clock skew simulation)
```
