# Designing a Storage Engine: 9 Decisions That Shape Everything

*How I chose the data structures, file formats, and algorithms for DucklingDB's storage foundation — and what I'd do differently.*

---

Every database, no matter how distributed or sophisticated, eventually bottlenecks at the same place: how you read and write bytes to disk. CockroachDB processes SQL queries, coordinates distributed transactions across continents, and replicates data via Raft consensus — but at the bottom of the stack, it's just a sorted key-value store writing to an LSM Tree.

I'm building DucklingDB — an educational distributed database inspired by CockroachDB — and the storage engine is the first thing I had to get right. Every decision here ripples upward: the wrong data structure choice at the bottom means performance cliffs, correctness bugs, or architectural dead ends at the top.

This post walks through the 9 design decisions I made for the storage foundation, the alternatives I considered, and — honestly — where I made pragmatic compromises.

---

## Table of Contents

1. [LSM Tree vs B-Tree](#1-lsm-tree-vs-b-tree)
2. [MemTable: Sorted Slice vs Skip List](#2-memtable-sorted-slice-vs-skip-list)
3. [WAL: Per-Write Fsync vs Batched Fsync](#3-wal-per-write-fsync-vs-batched-fsync)
4. [SSTable Format: Flat Records vs Block-Based](#4-sstable-format-flat-records-vs-block-based)
5. [Compaction: Leveled vs Size-Tiered vs FIFO](#5-compaction-leveled-vs-size-tiered-vs-fifo)
6. [Bloom Filters: Per-SSTable vs Per-Block](#6-bloom-filters-per-sstable-vs-per-block)
7. [Metadata Persistence: Dual-Slot vs WAL-Based](#7-metadata-persistence-dual-slot-vs-wal-based)
8. [MVCC Key Encoding: Descending vs Ascending Timestamps](#8-mvcc-key-encoding-descending-vs-ascending-timestamps)
9. [Clock: HLC vs Lamport vs TrueTime](#9-clock-hlc-vs-lamport-vs-truetime)

---

## 1. LSM Tree vs B-Tree

**The decision**: LSM Tree.

This is the fork-in-the-road decision. Every storage engine is either an LSM Tree or a B-Tree (or something exotic like a Fractal Tree, but those are rare). The choice shapes everything downstream — file format, compaction strategy, concurrency model, memory usage.

### How they differ

A **B-Tree** stores data in fixed-size pages (typically 4KB–16KB), organized in a balanced tree structure. Writes update pages in-place: find the page, modify it, write it back to the same location on disk.

An **LSM Tree** never modifies data in place. Writes go to an in-memory buffer (MemTable), which is periodically flushed to an immutable sorted file on disk (SSTable). Multiple SSTables are merged in the background (compaction).

### The trade-off triangle

Every storage engine trades between three types of amplification:


| Amplification | What it means                                 | B-Tree                                 | LSM Tree                                                 |
| ------------- | --------------------------------------------- | -------------------------------------- | -------------------------------------------------------- |
| **Write**     | How many bytes hit disk per byte of user data | Low (1 page write)                     | High (data rewritten during compaction — 10-30x typical) |
| **Read**      | How many reads to answer a point query        | Low (tree depth — typically 3-4 reads) | Medium-High (check MemTable + multiple SSTables)         |
| **Space**     | How much disk space vs actual data size       | Low (pages ~70% full)                  | Varies (temporary duplication during compaction)         |


The textbook summary is: **B-Trees are read-optimized. LSM Trees are write-optimized.** But reality is more nuanced.

### Why LSM Tree wins for DucklingDB

**Reason 1: CockroachDB uses an LSM Tree (Pebble).** DucklingDB is an educational reimplementation of CockroachDB's architecture. If I used a B-Tree, the entire upper stack — MVCC, transactions, Raft log storage — would require a different design. The LSM Tree is not just a storage choice; it's a load-bearing assumption in CockroachDB's architecture.

**Reason 2: Write-heavy workloads dominate in distributed databases.** Every Raft log entry is a write. Every transaction intent is a write. Every intent resolution is a write. Range splits, merges, and rebalancing — all writes. CockroachDB's storage layer sees far more writes than a typical single-node database because replication multiplies every user write by the replication factor (typically 3x).

**Reason 3: LSM Trees give you sorted output for free.** When you flush a MemTable, the SSTable is already sorted. When you compact SSTables, the merge produces sorted output. This property is critical for MVCC — we need to iterate over all versions of a key in timestamp order, and sorted storage gives us that with a simple seek.

**Reason 4: Immutable files are easy to reason about.** SSTables, once written, never change. There's no file locking, no torn pages, no write-ahead logging for individual page updates. The only mutable state is the MemTable (protected by the WAL) and the metadata file (protected by dual-slot writes). This simplicity matters enormously for an educational project.

### What I'm giving up

**Point reads are slower.** A B-Tree answers `Get("key")` in 3-4 disk reads (tree depth). My LSM Tree checks the MemTable (free), then potentially every SSTable at every level. Bloom filters mitigate this — a false-positive rate of 1% means 99% of unnecessary SSTable checks are avoided — but it's still more work than a B-Tree.

**Write amplification is real.** Data gets rewritten every time it's compacted from one level to the next. With a growth factor of 10 and 3 levels, a single key-value pair might be written to disk 30 times over its lifetime. For an educational project this doesn't matter. For a production database, this is why Pebble and RocksDB have spent years tuning compaction.

**Range scans across many levels are expensive.** The merge iterator must hold open one iterator per SSTable per level. For a cold range scan across 5 levels with 10 SSTables each, that's 50 open file handles and a 50-way merge. B-Trees just walk the leaf pages sequentially.

### The verdict

LSM Tree is the right call. The write pattern of a distributed database (Raft replication, transaction intents, background maintenance) favors write-optimized storage. And the educational goal of understanding CockroachDB's architecture requires matching its storage model.

---

## 2. MemTable: Skip List vs Other Ordered Structures

**The decision**: Skip list. Accept slightly more implementation complexity in exchange for a MemTable that already matches the shape of a production LSM engine.

The MemTable is the in-memory buffer that absorbs all incoming writes before they're flushed to disk. It needs to support three operations efficiently: insert, point lookup, and ordered iteration.

### The contenders


| Data Structure         | Insert                        | Point Lookup      | Iteration                  | Concurrency      | Memory Overhead                    |
| ---------------------- | ----------------------------- | ----------------- | -------------------------- | ---------------- | ---------------------------------- |
| **Skip list**          | O(log n) expected             | O(log n) expected | O(n) — follow bottom level | Can be lock-free | ~2 pointers per element per level  |
| **Sorted slice**       | O(n) — shift elements         | O(log n)          | O(n) — sequential          | Mutex required   | Minimal — just contiguous storage  |
| **Red-black tree**     | O(log n)                      | O(log n)          | O(n) — in-order traversal  | Mutex required   | 3 pointers + color bit per node    |
| **B-Tree (in-memory)** | O(log n)                      | O(log n)          | O(n) — leaf traversal      | Mutex required   | Better cache locality than RB tree |


### Why skip list

**It matches the problem better.** The MemTable is the mutable frontier of the LSM Tree. We need sorted inserts, point lookups, ordered iteration, and a clean path to multiple concurrent readers later. A skip list gives us all of that without page management or tree rotations.

**It keeps the “always sorted” invariant without forcing O(n) insertion.** A sorted slice is attractive when optimizing for implementation simplicity, but its insertion cost comes from shifting existing entries. A skip list preserves sorted order while making insertion and overwrite operations expected O(log n), which is a better fit for a write-heavy top layer.

**It aligns with production LSM designs.** LevelDB, RocksDB, and Pebble all rely on skip-list-style MemTables. DucklingDB is still an educational system, but choosing a skip list here keeps the architecture closer to the systems we're learning from.

### Why not sorted slice

The argument for a sorted slice is still legitimate: it is tiny, easy to explain, and cache-friendly during flush. But in DucklingDB's case, the MemTable is not just a pedagogical artifact. It is the long-term shape of the mutable top layer. Since we already know we want a skip list in the foundation, it is cleaner to build the semantics around that structure from the start.

### Why not a red-black tree

Red-black trees also give O(log n) insert and lookup, but they come with balancing logic and poor locality during iteration. A skip list is probabilistic instead of strictly balanced, but the implementation tends to be simpler and the iterator path is a natural fit for the read/merge patterns of an LSM engine.

### Concurrency and future-proofing

Even if the first MemTable implementation is still wrapped in a coarse engine-level lock, the skip list keeps the door open to more efficient concurrent reads later. CockroachDB uses a lock-free skip list (specifically, a modified version of Pebble's `arenaskl`) because:

1. **Concurrent Raft applies**: Multiple ranges on the same node can apply committed entries simultaneously, all writing to the same storage engine.
2. **Lock-free reads**: Readers never block writers in the common design. That is a natural direction for a mutable MemTable.

DucklingDB is not implementing Pebble's arena allocator yet, but the skip list gives us the same conceptual shape without forcing us to redesign the MemTable later.

### The verdict

Skip list is the pragmatic choice for DucklingDB's foundation. It preserves sorted order, supports expected O(log n) mutation and lookup, exposes a natural iterator, and matches the architecture of the production LSM engines we're studying.

---

## 3. WAL: Per-Write Fsync vs Batched Fsync

**The decision**: Per-write fsync for correctness. Batch optimization available via the `Batch` interface.

### The durability problem

When you call `file.Write()` in Go, the data goes to the OS page cache — a RAM buffer managed by the kernel. If the process crashes, the data is still in the page cache and the OS will eventually write it to disk. But if the **power fails**, the page cache is gone and your data is lost.

`file.Sync()` (which calls `fsync()`) forces the OS to flush the data to physical storage. After `Sync()` returns successfully, the data survives a power failure.

### The cost of fsync

Fsync is the most expensive operation in a database. On a typical SSD:


| Operation           | Latency        |
| ------------------- | -------------- |
| Write to page cache | ~1 μs          |
| Fsync to SSD        | ~200 μs – 2 ms |
| Fsync to HDD        | ~5 – 15 ms     |


That's a 200x–15,000x difference. If you fsync after every single `Put`, your maximum write throughput on an SSD is:

```
1 / 0.001s = 1,000 writes/second (at 1ms per fsync)
```

That's... not great. Production databases need hundreds of thousands of writes per second.

### The options

**Option A: Fsync per write (maximum durability)**

- Every `Append()` call fsyncs immediately
- Zero data loss on crash — every acknowledged write is durable
- Maximum throughput: ~1,000–5,000 writes/second

**Option B: Batched fsync (throughput optimized)**

- Accumulate multiple writes, then fsync once
- A `Batch` of 100 writes gets one fsync — effectively 100,000 writes/second
- Risk: if you crash between appending and fsyncing, you lose the batch
- But: the application only considers writes "committed" after `Batch.Commit()` returns, which includes the fsync

**Option C: Group commit (what production databases do)**

- Multiple concurrent writers each submit a write
- A dedicated background goroutine collects all pending writes, batches them into one WAL append + fsync, then notifies all waiters
- Throughput: proportional to concurrency × batch size
- Complexity: significantly higher (condition variables, channel coordination)

**Option D: No fsync (YOLO mode)**

- Rely on the OS page cache to eventually flush
- Maximum throughput — limited only by memory bandwidth
- Data loss window: up to 30 seconds of writes (default Linux `dirty_expire_centisecs`)
- Some databases offer this as a "speed over safety" option

### My choice

**Per-write fsync as the default, with `Batch` for amortization.**

Here's why:

1. **Correctness first.** DucklingDB is an educational project. A storage engine that loses data under any normal failure scenario is a broken storage engine. I'd rather explain "writes are slow because we fsync every time" than debug a data loss bug at 2am.
2. **The Batch interface solves the performance problem.** When the upper layers (transactions, Raft apply) need to write multiple keys atomically, they use `NewBatch()`. The batch accumulates entries in memory, writes them all to the WAL in one `Write()` call, then fsyncs once. One fsync for 100 entries is 100x faster than 100 fsyncs.
3. **Group commit can be added later.** If Milestone 4 (Raft) reveals that concurrent writers are waiting on each other's fsyncs, I can add a group commit layer between the callers and the WAL. The WAL itself doesn't need to change — the batching happens upstream.

### What CockroachDB/Pebble does

Pebble uses a **WAL with group commit and optional sync modes**:

- `Sync: true` (default): the write is not acknowledged until fsync completes
- `Sync: false`: the write is acknowledged after the OS page cache write — faster, but data loss risk
- Under the hood, Pebble batches concurrent sync writes into a single fsync call

We're matching the `Sync: true` behavior with our per-write fsync, and the batch behavior with our `Batch` interface. The group commit optimization is a production concern we can defer.

### Napkin math: is per-write fsync acceptable?

For DucklingDB running on a local SSD:

- Single-key writes: ~1,000–5,000/second (limited by fsync)
- Batched writes (100 per batch): ~100,000–500,000/second (limited by WAL bandwidth)
- MemTable flush (sequential write): ~100 MB/s+ (limited by SSD write bandwidth)

For an educational project running on localhost, this is more than enough. CockroachDB running TPC-C benchmarks does ~50,000 transactions/second on a single node — and each transaction uses batched writes.

---

## 4. SSTable Format: Flat Records vs Block-Based

**The decision**: Start with flat records. Add block-based format as an optimization later.

### The two approaches

**Flat record format** (what the book uses, what we start with):

```
[record 0: klen|vlen|tomb|key|value]
[record 1: klen|vlen|tomb|key|value]
...
[record N-1]
[offset index: int64 per record]
[footer: count + index_offset]
```

Each record is independently addressable via its offset in the index. Binary search reads `O(log n)` records to find a key.

**Block-based format** (what LevelDB/Pebble/RocksDB use):

```
[block 0: multiple records, possibly compressed]
[block 1: multiple records, possibly compressed]
...
[index block: last_key_per_block → block_offset]
[bloom filter block]
[footer]
```

Records are grouped into ~4KB blocks. Binary search finds the right block, then a linear scan within the block finds the key. Blocks can be independently compressed.

### Why flat records first

**Simplicity.** A flat record SSTable is trivially correct:

- Write: append records sequentially, build the offset index, write the footer
- Read: binary search on offsets, seek to the offset, read the record
- No block boundaries, no dMemTableecompression, no restart points

The entire writer is ~40 lines of code. The reader is ~60 lines. There's nothing subtle about it.

**Good enough for MemTable-sized SSTables.** Each SSTable is flushed from a 4MB MemTable. At 100 bytes/record, that's ~40,000 records. The offset index is 40,000 × 8 bytes = 320KB. A binary search reads at most `log2(40,000) ≈ 16` records. That's 16 disk reads for a point lookup — not great, but acceptable.

### When block-based format matters

**Compression.** The flat format stores every key in full. MVCC keys like `/table/42/row/1@t=1711234567` and `/table/42/row/1@t=1711234568` share a long common prefix. Block-based formats use **prefix compression** — within a block, store only the differing suffix for each key after the first. This can reduce key storage by 50–80%.

**Cache efficiency.** A 4KB block maps neatly to one OS page. Reading a block pulls multiple adjacent records into CPU cache. With flat records, each binary search step reads from a random file offset — cache-unfriendly.

**Large SSTables.** After compaction, an L1 or L2 SSTable might be 64MB+. An offset index for 640,000 records is 5MB — that's a lot of memory to hold per SSTable. Block-based indexing is sparser: one index entry per block (every ~40 records), so the index is ~40x smaller.

### The upgrade path

This is marked as "deferrable" in the M1 roadmap (step B.6). The `SSTableWriter` and `SSTableReader` are separate types behind the `Engine` interface — swapping the file format is a self-contained change. Nothing above the storage layer knows or cares about the SSTable's internal layout.

When we add block-based format:

1. Add `BlockWriter` and `BlockReader` types
2. Update `SSTableWriter` to write blocks instead of flat records
3. Update `SSTableReader` to do two-level lookup (block index → block → record)
4. Add Snappy compression per block
5. Add prefix compression within blocks

All existing tests continue t pass because the external interface doesn't change.

### What Pebble/RocksDB does

Pebble's SSTable format (inherited from LevelDB) uses:

- 4KB data blocks with prefix compression and restart points every 16 keys
- A separate index block mapping last-key → block-handle
- Optional per-block Snappy/Zstd compression
- Per-table and per-block bloom filters
- Properties block for statistics (key count, value sizes, compression ratio)

This is the gold standard, but it's also ~5,000 lines of code in Pebble. For an educational project, flat records give us a working system in 100 lines. We can add sophistication once the upper layers (MVCC, transactions, Raft) are working.

---

## 5. Compaction: Leveled vs Size-Tiered vs FIFO

**The decision**: Leveled compaction with a configurable growth factor.

This is one of the most consequential decisions in LSM Tree design. Compaction determines how SSTables are organized, when they're merged, and how much amplification you pay.

### The three strategies

**Leveled compaction** (LevelDB, Pebble, RocksDB default):

```
L0: [a-e] [b-d] [c-g]          ← overlapping OK at L0
L1: [a-f] [g-m] [n-z]          ← non-overlapping within each level
L2: [a-d] [e-j] [k-p] [q-z]   ← non-overlapping, 10x bigger than L1
```

- When L0 has too many files (or a level exceeds its size target), merge files from level N into level N+1
- **Guarantee**: each level (except L0) has non-overlapping key ranges
- **Read amplification**: low — at most one SSTable per level needs checking (binary search on ranges)
- **Write amplification**: high — worst case, one L1 SSTable overlaps with ALL of L2, rewriting the entire level
- **Space amplification**: low — ~10% temporary overhead during compaction

**Size-tiered compaction** (Cassandra, ScyllaDB):

```
Tier 0: [small files, recently flushed]
Tier 1: [medium files, merged from tier 0]
Tier 2: [large files, merged from tier 1]
```

- When enough SSTables of similar size accumulate, merge them into one larger SSTable
- **No guarantee** about non-overlapping ranges within a tier
- **Read amplification**: high — must check multiple SSTables per tier
- **Write amplification**: low — each byte is written ~O(log n) times total
- **Space amplification**: high — up to 2x during compaction (old + new SSTables coexist)

**FIFO compaction** (RocksDB option for time-series data):

```
Just delete the oldest SSTable when disk is full.
```

- No merging at all. SSTables are dropped by age.
- Only works for TTL (time-to-live) data — you must be OK with old data disappearing
- **Read amplification**: worst — every SSTable must be checked
- **Write amplification**: minimal — data is written once
- **Space amplification**: none — no duplication

### The amplification trade-offs


| Strategy        | Write Amp     | Read Amp                  | Space Amp       |
| --------------- | ------------- | ------------------------- | --------------- |
| **Leveled**     | High (10–30x) | Low (1 SSTable/level)     | Low (~10%)      |
| **Size-tiered** | Low (2–4x)    | High (many SSTables/tier) | High (up to 2x) |
| **FIFO**        | Minimal (1x)  | Worst                     | None            |


### Why leveled compaction

**Reason 1: Read performance matters more than write amplification for our use case.** DucklingDB will run MVCC reads for every transaction. Every `MVCCGet` resolves to a point lookup or short scan on the engine. With leveled compaction, that's at most 1 SSTable per level to check (plus bloom filter skips). With size-tiered, you might check 5–10 SSTables per tier.

**Reason 2: CockroachDB/Pebble uses leveled compaction.** Pebble defaults to leveled compaction precisely because CockroachDB's workload is read-heavy at the storage layer (every Raft proposal reads the current state, every SQL query reads through MVCC).

**Reason 3: Non-overlapping ranges enable efficient range scans.** A scan over `[start, end)` at level L only touches SSTables whose key range overlaps with `[start, end)`. With non-overlapping ranges, that's typically 1–2 SSTables per level. Size-tiered compaction, with its overlapping ranges, might touch every SSTable.

**Reason 4: Predictable space usage.** During leveled compaction, the temporary space overhead is bounded (you're rewriting one level at a time). Size-tiered compaction can temporarily double disk usage during a major compaction — a nasty surprise on a disk that's 60% full.

### The growth factor parameter

The **growth factor** determines the size ratio between adjacent levels. Pebble defaults to 10:

```
L1 target: 64 MB
L2 target: 640 MB (10x L1)
L3 target: 6.4 GB (10x L2)
L4 target: 64 GB (10x L3)
```

A higher growth factor means:

- Fewer levels (less read amplification)
- More data per level (more write amplification during compaction — more SSTables to merge)

A lower growth factor (e.g., 4) means:

- More levels (more read amplification)
- Less data per level (less write amplification per compaction)

DucklingDB defaults to a growth factor of 10 (matching Pebble) with a configurable `LevelGrowthFactor` in `LSMOptions`. For an educational project running on localhost, the default is fine for any reasonable data size.

### What I'd reconsider

If DucklingDB needed to handle **write-heavy, time-series workloads** (e.g., storing Raft log entries with sequential timestamps), size-tiered compaction might be worth experimenting with. The sequential write pattern means SSTables have minimal key overlap, which negates size-tiered's biggest weakness (high read amplification from overlapping ranges).

RocksDB actually supports multiple compaction strategies per column family — you could use leveled for user data and FIFO for Raft logs. That's a production optimization far beyond our scope.

---

## 6. Bloom Filters: Per-SSTable vs Per-Block

**The decision**: Per-SSTable bloom filter. Simple and effective.

### The problem bloom filters solve

Without a bloom filter, every `Get("key")` must check every SSTable:

```
Get("user:alice"):
  MemTable     → miss     (free — in memory)
  L0 SSTable 1 → miss     (1 disk read for binary search)
  L0 SSTable 2 → miss     (1 disk read)
  L1 SSTable 3 → HIT      (1 disk read)

  Total: 3 disk reads, 2 of which were wasted.
```

With bloom filters:

```
Get("user:alice"):
  MemTable     → miss     (free)
  L0 SSTable 1 → bloom says NO  (0 disk reads!)
  L0 SSTable 2 → bloom says NO  (0 disk reads!)
  L1 SSTable 3 → bloom says MAYBE → check → HIT (1 disk read)

  Total: 1 disk read. 2 wasted reads avoided.
```

### Per-SSTable vs per-block

**Per-SSTable**: One bloom filter for the entire SSTable, loaded into memory when the SSTable is opened. Every `Get` checks this filter before doing any disk I/O.

**Per-block**: One bloom filter per data block, stored in a separate metadata block. On `Get`, first check the block-level bloom filter to find which block (if any) might contain the key, then read only that block.


| Approach        | Memory cost                               | Effectiveness                 | Complexity                              |
| --------------- | ----------------------------------------- | ----------------------------- | --------------------------------------- |
| **Per-SSTable** | ~12 bits/key × all keys in SSTable        | Avoids entire SSTable reads   | Low — one check per SSTable             |
| **Per-block**   | Same total bits, but can be loaded lazily | Avoids individual block reads | Higher — need block index + bloom index |


### Why per-SSTable

**It's simpler.** The bloom filter is built during SSTable creation, serialized into the file footer, and loaded into memory when the SSTable is opened. One `MayContain` call per `Get` per SSTable. No block-level index lookups.

**The memory cost is small.** At 10 bits per key (for a 1% false positive rate):

- 4MB SSTable ÷ 100 bytes/entry = 40,000 keys
- Bloom filter: 40,000 × 10 bits = 50 KB per SSTable
- With 20 open SSTables: 1 MB total

One megabyte of memory to avoid ~95% of unnecessary disk reads is an excellent trade-off.

**Per-block bloom filters only help with the block-based SSTable format.** Since we're starting with flat records (Decision #4), there are no blocks to filter. Per-SSTable is the only option that makes sense.

### When per-block would matter

If we upgrade to block-based SSTables and have very large SSTables (hundreds of MB), per-block bloom filters let us avoid loading the entire bloom filter into memory. Instead, we check the block-level bloom on demand, loading only the relevant portion. Pebble does this for its largest SSTables.

### Choosing parameters

For a target false positive rate of 1%:

- Bits per key: `m/n = -ln(0.01) / (ln2)^2 ≈ 9.58` → use 10 bits/key
- Hash functions: `k = (m/n) × ln2 ≈ 6.93` → use 7 hash functions
- Implementation: double hashing (`h(i) = h1 + i*h2`) avoids computing 7 independent hashes

These are the same parameters LevelDB, RocksDB, and Pebble use.

---

## 7. Metadata Persistence: Dual-Slot vs WAL-Based

**The decision**: Dual-slot metadata file with CRC32 checksums.

### What metadata needs to survive

The LSM engine needs to know, after a crash:

- Which SSTable files exist on disk
- Which level each SSTable belongs to
- The current version number (monotonically increasing)

If the metadata is lost or corrupted, the engine doesn't know which files are valid. Orphaned SSTable files accumulate, compaction history is lost, and the level structure is destroyed.

### The options

**Option A: Dual-slot file (what the book uses)**

- Two copies of the metadata: `meta0` and `meta1`
- Each write goes to the OLDER copy
- On read, use the copy with the higher valid version
- If we crash mid-write, the other copy is still valid
- Crash-safe by construction

**Option B: MANIFEST WAL (what LevelDB/Pebble/RocksDB uses)**

- A separate write-ahead log (called MANIFEST) that records every metadata change as a "version edit"
- Version edit: "add SSTable X to L1, remove SSTables Y and Z from L0"
- On open, replay the MANIFEST to reconstruct the level structure
- Periodically snapshot the full state to avoid replaying a long log
- The MANIFEST file itself has a CRC32 per record and is fsynced

**Option C: Single file with atomic rename**

- Write the full metadata to a temp file
- `rename(tmp, metadata)` — atomic on POSIX filesystems
- If we crash before rename, the old metadata file is still there
- If we crash during rename, POSIX guarantees the rename is atomic (it either completes or doesn't)

### Why dual-slot

**It's the simplest crash-safe approach.** The book's `KVMetaStore` is ~80 lines of code. The dual-slot invariant is easy to verify: exactly one slot is always valid (the one with the higher version and a correct CRC32). There's no log replay, no version edits, no snapshot management.

**It handles the failure modes clearly:**


| Failure scenario               | Dual-slot behavior                                                                  |
| ------------------------------ | ----------------------------------------------------------------------------------- |
| Clean shutdown                 | Both slots valid, higher version wins                                               |
| Crash during write to slot A   | Slot B still has the previous valid version                                         |
| Corruption of slot A (bit rot) | Slot B is valid, slot A is ignored (bad CRC)                                        |
| Both slots corrupted           | Game over — but this requires two independent corruptions (astronomically unlikely) |


**Metadata is small.** DucklingDB will have at most ~20 SSTables. The metadata JSON is < 1KB. Writing the entire metadata for every change (not just a delta) is cheap. The MANIFEST approach (delta-based) only pays off when metadata is large — thousands of SSTables across hundreds of levels.

### What Pebble/RocksDB does and why

Pebble uses a MANIFEST WAL because production CockroachDB nodes can have **thousands of SSTables** across 7 levels. Writing full metadata for every compaction would be expensive. The MANIFEST records only the diff ("add file X, remove files Y and Z"), keeping writes small.

The MANIFEST also supports **atomic multi-file operations** — a compaction that creates 3 new SSTables and removes 5 old ones is recorded as a single version edit. If we crash mid-compaction, the MANIFEST either has the edit (compaction completed) or doesn't (roll back to previous state).

For DucklingDB, dual-slot handles this by simply writing the entire state after each compaction. With < 20 SSTables, this is one small JSON write + fsync — fast and correct.

### The atomic rename alternative

Option C (atomic rename) is elegant but has a subtle problem: **it doesn't survive directory corruption.** The `rename` syscall is atomic for the file's data, but the directory entry might not be fsynced. If the power fails after `rename` but before the directory is flushed to disk, the file might exist under the old name, the new name, or neither.

The fix is to `fsync` the directory after the rename — but now you have two fsyncs (file + directory), and the code complexity is similar to dual-slot. Dual-slot also survives directory fsync failures because it never renames — it overwrites in place.

---

## 8. MVCC Key Encoding: Descending vs Ascending Timestamps

**The decision**: Descending timestamp order (newest first). This is the most counterintuitive decision and the one I'm most confident about.

### The problem

MVCC stores multiple versions of every key. When you read "as of timestamp T", you need the most recent version at or before T. The key encoding determines how versions sort in the LSM Tree, which determines how efficient reads are.

### The two options

**Ascending timestamps** (natural order):

```
"user:alice" @ t=100   →  "user:alice\x00" + encode(100)
"user:alice" @ t=200   →  "user:alice\x00" + encode(200)
"user:alice" @ t=300   →  "user:alice\x00" + encode(300)

Sort order: t=100, t=200, t=300 (oldest first)
```

**Descending timestamps** (inverted order via bitwise complement):

```
"user:alice" @ t=100   →  "user:alice\x00" + encode(^100)
"user:alice" @ t=200   →  "user:alice\x00" + encode(^200)
"user:alice" @ t=300   →  "user:alice\x00" + encode(^300)

Sort order: t=300, t=200, t=100 (newest first)
```

### Why descending wins

**Most reads want the latest version.** The overwhelmingly common read pattern is "give me the current value of this key" — i.e., the most recent version. With descending order, a `Seek("user:alice\x00")` lands on the metadata key, and the very next entry is the newest version. One seek, one next. Done.

With ascending order, finding the latest version requires seeking to the END of the key's version range, which means seeking past all old versions. For a key with 100 historical versions, that's 100 entries to skip.

**"As of timestamp T" reads are efficient.** To read "user:alice as of T=250":

With descending: `Seek("user:alice\x00" + encode(^250))` → lands at the first version with timestamp ≤ 250 (which is t=200, the answer). One seek.

With ascending: `Seek("user:alice\x00" + encode(250))` → lands at t=250 or higher. You need to `Prev()` to find the version at or before T. If there are many versions between T and the nearest one below it, you might scan backward for a while.

**Garbage collection is simpler.** During compaction, old versions are at the END of each key's range (they have the highest sort position after inversion). The GC logic is: "keep the first N versions after the metadata key; discard the rest." With ascending order, old versions are at the BEGINNING, interleaved with newer versions in the sort order.

### The cost of descending

**Write timestamps look "backward" in the raw bytes.** Debugging hex dumps of the LSM engine's keys is confusing because `t=300` encodes to a smaller byte value than `t=100`. This is a developer experience issue, not a correctness issue. Good tooling (a key decoder for debugging) solves it.

**Prefix iteration is slightly awkward.** To iterate all versions of "user:alice" in chronological order (oldest to newest), you seek to the metadata key, skip it, then iterate forward — but the versions come out newest-to-oldest. You'd need to either collect and reverse them, or use `Prev()` from the end of the range. CockroachDB handles this fine.

### What CockroachDB does

CockroachDB uses descending timestamp encoding — exactly what we're doing. From the CockroachDB design doc:

> *MVCC keys are encoded as `<key><timestamp>` with the timestamp encoded in descending order so that the most recent version is immediately after the unversioned metadata key.*

This isn't a coincidence. The read pattern of a distributed transactional database strongly favors "newest first" — every read for a current value, every intent check, every timestamp cache lookup wants the latest version.

---

## 9. Clock: HLC vs Lamport vs TrueTime

**The decision**: Hybrid Logical Clock (HLC). It gives us the causal ordering of Lamport clocks with timestamps that stay close to real time.

### The problem

In a distributed database, events happen on different nodes with different wall clocks. We need timestamps that:

1. **Order causally**: If event A caused event B, then `timestamp(A) < timestamp(B)`
2. **Are comparable**: A timestamp from node A can be meaningfully compared to a timestamp from node B
3. **Are close to real time**: Timestamps should be meaningful to humans and to time-based operations (e.g., "read as of 5 minutes ago")

No single-node wall clock satisfies all three. Clocks drift, leap seconds happen, NTP corrections can move time backward.

### The contenders

**Lamport clocks** (logical only):

```
Timestamp = single integer counter
On local event: counter++
On receive(remote_counter): counter = max(counter, remote_counter) + 1
```

- ✅ Perfect causal ordering
- ❌ No connection to real time. Timestamp "42" tells you nothing about when it happened.
- ❌ Can't do "read as of 5 minutes ago" — no concept of minutes.

**TrueTime** (Google Spanner):

```
Timestamp = [earliest, latest] time interval
API: TrueTime.Now() → (earliest, latest)
Wait out the uncertainty: sleep until earliest > last_commit_timestamp
```

- ✅ Real timestamps from atomic clocks + GPS receivers
- ✅ Bounded uncertainty (typically ~7ms)
- ❌ Requires specialized hardware (atomic clocks in every data center)
- ❌ Not available outside Google Cloud (Spanner's TrueTime API is proprietary)
- ❌ Commit latency includes the uncertainty wait (~7ms minimum)

**Hybrid Logical Clock** (HLC):

```
Timestamp = (physical_time, logical_counter)
On local event:
  physical = max(physical, wall_clock())
  if physical didn't advance: logical++
  else: logical = 0
On receive(remote):
  physical = max(physical, remote.physical, wall_clock())
  logical = max of relevant logical counters + 1
```

- ✅ Causal ordering (same as Lamport, but with a physical component)
- ✅ Physical component stays within `maxOffset` of real time (typically 250–500ms)
- ✅ No special hardware — works with NTP-synchronized clocks
- ⚠️ No bounded uncertainty like TrueTime — uses an "uncertainty window" instead

### Why HLC

**It's what CockroachDB uses.** CockroachDB's entire transaction model — write intents, timestamp cache, serializable isolation — is built around HLC timestamps. The "uncertainty window" mechanism (a transaction doesn't trust timestamps from other nodes within `maxOffset` of its own read timestamp) is HLC's solution to the problem TrueTime solves with hardware.

**It works everywhere.** HLC only requires NTP time synchronization, which is available on every modern OS. No atomic clocks, no GPS receivers, no Google-specific infrastructure. DucklingDB running on a laptop with NTP works the same as CockroachDB running in a data center.

**It's simple to implement.** The core HLC algorithm is ~30 lines of code. The `Clock` struct holds a mutex, the last physical time, and the logical counter. `Now()` and `Update()` are the only public methods.

### The uncertainty window trade-off

HLC's biggest weakness compared to TrueTime is how it handles clock skew. In Spanner, the commit protocol waits out the uncertainty interval (~7ms), guaranteeing that no future reader can observe a stale value. In CockroachDB with HLC, the protocol instead detects uncertainty violations and restarts the transaction.

Here's how it works:

1. Transaction T starts at timestamp `t` on node A
2. T reads a key on node B, which has a value at timestamp `t'` where `t < t' < t + maxOffset`
3. Is `t'` truly in the future, or is B's clock just ahead of A's?
4. We can't tell — so T restarts at `t' + 1` and marks node B as "certain" (no more uncertainty restarts for reads from B)

This means:

- **Normal case (clocks within maxOffset)**: at most one restart per node per transaction
- **Worst case (all nodes have different offsets)**: one restart per node touched by the transaction
- **If clocks are well-synchronized (< maxOffset skew)**: most transactions never restart

For DucklingDB on localhost, all "nodes" share the same physical clock, so the uncertainty window is effectively zero. We simulate clock skew for testing using `ManualClock` with artificial offsets.

### What about Lamport clocks?

Lamport clocks are tempting because they're simpler — just a counter. But the loss of connection to real time is fatal for a database:

- **GC is impossible**: How do you garbage-collect data "older than 1 hour" if timestamps are just integers?
- **TTL is impossible**: `CREATE TABLE ... WITH ttl = '7 days'` has no meaning without real time.
- **Human debugging is impossible**: "The write at timestamp 4,271,856,923 failed" tells you nothing.
- **Cross-system integration is impossible**: How do you sync with another database or service that uses wall-clock timestamps?

HLC gives you the best of both worlds: causal ordering (from the logical component) plus meaningful time (from the physical component).

---

## Summary of Decisions


| #   | Decision             | Choice                      | Key Reason                                                  |
| --- | -------------------- | --------------------------- | ----------------------------------------------------------- |
| 1   | Storage model        | LSM Tree                    | Write-heavy distributed workload; matches CockroachDB       |
| 2   | MemTable structure   | Skip list                   | Ordered mutable frontier; natural fit for LSM write path    |
| 3   | WAL sync strategy    | Per-write fsync + Batch     | Correctness first; batch amortizes cost                     |
| 4   | SSTable format       | Flat records (blocks later) | Start simple; block format is a non-breaking upgrade        |
| 5   | Compaction strategy  | Leveled                     | Low read amplification for MVCC reads; matches Pebble       |
| 6   | Bloom filter scope   | Per-SSTable                 | Simple; 1% false positive rate for 50KB memory/table        |
| 7   | Metadata persistence | Dual-slot                   | Simplest crash-safe approach for small metadata             |
| 8   | MVCC timestamp order | Descending                  | Newest-first reads; one seek for latest version             |
| 9   | Distributed clock    | HLC                         | Causal ordering + real time; works without special hardware |


### The recurring theme

You might notice a pattern: **almost every decision favors clarity without abandoning the core architecture.** Skip list over more elaborate concurrent structures. Flat records over blocks. Dual-slot over MANIFEST. Per-SSTable bloom over per-block.

This is deliberate. DucklingDB is an educational project. The goal is understanding, not performance records. Every decision is made to be:

1. **Correct** — no edge cases that silently corrupt data
2. **Simple** — easy to implement, test, debug, and explain
3. **Upgradeable** — can be swapped for the "real" solution behind an interface

The `Engine` interface is the enabler of this strategy. Every decision above the interface doesn't know or care which data structures are below. When the time comes to optimize, we swap the implementation — not the architecture.

---

## Further Reading

- [LSM-Based Storage Techniques: A Survey](https://arxiv.org/abs/1812.07527) — comprehensive overview of LSM Tree variants and optimizations
- [Designing Data-Intensive Applications](https://dataintensive.net/) — Chapter 3 covers B-Trees vs LSM Trees with excellent diagrams
- [Pebble Design Doc](https://github.com/cockroachdb/pebble/blob/master/docs/rocksdb.md) — CockroachDB's storage engine design rationale
- [CockroachDB Design Doc](https://github.com/cockroachdb/cockroach/blob/master/docs/design.md) — MVCC encoding, HLC, and transaction design
- [HLC Paper](http://www.cse.buffalo.edu/tech-reports/2014-04.pdf) — "Hybrid Logical Clocks" by Kulkarni et al.
- [Monkey: Optimal Navigable Key-Value Store](https://stratos.seas.harvard.edu/files/stratos/files/monkeysgd.pdf) — formal analysis of bloom filter/compaction trade-offs in LSM Trees
