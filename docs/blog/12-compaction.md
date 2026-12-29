# Level-Based Compaction — Keeping the LSM Tree Healthy

How DucklingDB merges SSTables across levels, strips tombstones, and stays crash-safe throughout.

---

## The problem without compaction

Each MemTable flush produces one new SSTable on disk. Over time:

```
L0: sst-000000.sst  sst-000001.sst  sst-000002.sst  sst-000003.sst  ...
```

Three things go wrong without compaction:

**1. Read amplification** — a `Get` must search every L0 file because they can overlap. 20 files × 10 disk reads each = 200 reads for one key lookup.

**2. Space amplification** — the same key can appear in multiple files. If `user:42` was written 100 times and each flush captured one write, 99 of those SSTable entries are dead weight.

**3. Tombstones never die** — a deletion marker (tombstone) must remain until there is no older copy of the key anywhere below it. Without compaction that's forever.

Compaction solves all three: it merges multiple SSTables into one, keeps only the newest value per key, and strips tombstones once they reach the bottom level.

---

## The level structure

SSTables are organized into levels. L0 is special: it receives freshly flushed MemTables and can have overlapping key ranges (two L0 files may both contain `user:42`). L1 and below have non-overlapping key ranges within each level — this is the invariant that compaction establishes.

```
L0: [ sst-A ]  [ sst-B ]  [ sst-C ]   ← overlapping OK, newest data
L1: [ sst-D  ←─────────────────────→ ]   ← non-overlapping, merged from L0
L2: [ sst-E  ←────────────────────────────────────────────────→ ]   ← deeper, older
```

The invariant: after any compaction, each file at L1+ covers a unique, non-overlapping key range within its level.

---

## The growth factor

We don't want to compact after every single flush — that would be too expensive. Instead, each level has a file-count threshold. When a level exceeds its threshold, it compacts into the next level.

Thresholds grow geometrically:

```
threshold(0) = L0Threshold                       (e.g., 4)
threshold(1) = L0Threshold × GrowthFactor        (e.g., 40)
threshold(2) = L0Threshold × GrowthFactor²       (e.g., 400)
```

With GrowthFactor=10 and L0Threshold=4: L0 compacts at 4 files, L1 at 40 files, L2 at 400. Each level acts as a buffer that absorbs input from above. The deeper the level, the less frequently it compacts — by design, because deeper compactions process more data.

---

## Tombstone stripping at the bottom level

Tombstones are deletion markers. The key rule:

> A tombstone must be preserved as long as there is any older copy of the key at a lower level.

During compaction, the `MergeIterator` surfaces tombstones from newer sources. If the compaction target is the deepest level with any data, there is no older copy anywhere — the tombstone has done its job and can be removed entirely.

```
L0: DEL(user:42)         ← tombstone
L1: user:42 = "alice"    ← older value

Compact L0 + L1 → new L1 (bottom level):
  MergeIterator produces: DEL(user:42)  (tombstone wins over older value)
  DeletedFilterIterator strips it
  Result: user:42 is completely absent from the new L1 SSTable
```

If L2 existed with another copy of `user:42`, we could NOT strip the tombstone from L1 — it still needs to shadow that L2 copy.

---

## Atomicity — the crash-safe write order

Compaction involves three stages:

```
1. Write new SSTable to disk      ← crash here: new file exists, metadata untouched
2. Save new metadata (MetaStore)  ← crash here: new metadata valid, old files still there
3. Delete old files               ← crash here: orphaned files, but harmless
```

This ordering is intentional:

- **Crash during step 1**: Metadata still points to the old files. The new (partial) SSTable is an orphan — ignored on restart. No data lost.
- **Crash during step 2**: `MetaStore`'s dual-slot scheme means at least one slot still holds the previous valid metadata. Old files are intact. No data lost.
- **Crash during step 3**: New metadata is already saved. Old files are still present but no longer referenced. A cleanup pass can remove them on next startup. No data lost.

Every crash scenario is recoverable. The key insight: write the new truth to disk *before* you commit to it in metadata.

---

## Implementation walkthrough

### The Compactor struct

```go
type Compactor struct {
    dir    string
    meta   *MetaStore
    nextID atomic.Uint64  // thread-safe SSTable ID generator
    opts   CompactionOptions
    mu     sync.Mutex     // serializes compaction operations
}
```

`nextID` uses `atomic.Uint64` for thread-safe increment:

```go
func (c *Compactor) allocID() uint64 {
    return c.nextID.Add(1) - 1  // returns old value, atomically increments
}
```

### FlushMemTable

```go
func (c *Compactor) FlushMemTable(mem *MemTable) error {
    name := sstableFilename(c.allocID())
    WriteSSTableFromIterator(path, mem.NewIterator())  // write to disk first

    meta, _ := c.meta.Load()
    meta.Levels[0] = append([]string{name}, meta.Levels[0]...)  // prepend = newest first
    return c.meta.Save(meta)
}
```

Why prepend to L0? L0 files can overlap, so read order matters. The newest flush should be checked first. Prepending ensures `Levels[0][0]` is always the newest L0 file.

### Level threshold calculation

```go
func (c *Compactor) levelThreshold(level int) int {
    t := c.opts.L0Threshold
    for i := 0; i < level; i++ {
        t = int(float64(t) * c.opts.GrowthFactor)
    }
    return t
}
```

For `L0Threshold=4, GrowthFactor=10`:
- `levelThreshold(0)` = 4
- `levelThreshold(1)` = 40
- `levelThreshold(2)` = 400

### MaybeTriggerCompaction — cascade loop

```go
func (c *Compactor) MaybeTriggerCompaction() error {
    for {
        meta, _ := c.meta.Load()
        level := c.firstOverThreshold(meta)
        if level < 0 { return nil }

        c.compactLevelLocked(level, level+1)
        // loop: compacting L0→L1 may push L1 over its threshold
    }
}
```

The loop is essential. Compacting L0 into L1 might push L1 over *its* threshold, which then needs to compact into L2, and so on. A single pass could leave the engine in an unbalanced state.

### compactLevelLocked — the core

```go
func (c *Compactor) compactLevelLocked(fromLevel, toLevel int) error {
    // 1. Load metadata, extend levels slice if needed
    meta, _ := c.meta.Load()

    // 2. Open all readers — fromLevel files first (newer), then toLevel (older)
    allFiles := append(fromFiles, toFiles...)
    for _, name := range allFiles {
        readers = append(readers, OpenSSTable(...))
    }
    defer closeSSTableReaders(readers)

    // 3. Build merge iterator — lower index = higher priority = newer
    iters := [fromLevel iters..., toLevel iters...]
    merged := NewMergeIterator(iters)

    // 4. Strip tombstones at bottom level
    if c.isBottomLevel(meta, toLevel) {
        merged = NewDeletedFilterIterator(merged)
    }

    // 5. Write new SSTable
    WriteSSTableFromIterator(newPath, merged)  // iter.Close() called inside

    // 6. Update metadata
    meta.Levels[fromLevel] = nil
    meta.Levels[toLevel] = []string{newName}
    c.meta.Save(meta)

    // 7. Delete old files (best-effort)
    for _, name := range allFiles { os.Remove(...) }
}
```

The ordering of iterators in step 3 is critical. `fromLevel` files are passed first, giving them lower indices in `iters`. `MergeIterator.pickWinner` breaks ties on key equality by preferring the lower index:

```go
if cmp < 0 || (cmp == 0 && idx < winner) {
    winner = idx  // lower index wins on tie = newer file wins
}
```

So when the same key exists in both L0 and L1, the L0 version always wins — the `newer source beats older source` rule.

### isBottomLevel

```go
func (c *Compactor) isBottomLevel(meta MetaData, toLevel int) bool {
    for i := toLevel + 1; i < len(meta.Levels); i++ {
        if len(meta.Levels[i]) > 0 {
            return false
        }
    }
    return true
}
```

Checks whether any level below `toLevel` has data. If yes, tombstones must be preserved. If no, tombstones can be stripped.

---

## The full SSTable lifecycle

```
MemTable write
     ↓
FlushMemTable → sst-000000.sst → Levels[0] = ["sst-000000.sst"]

(repeat until L0Threshold reached)

MaybeTriggerCompaction:
  merge L0 files + L1 files → sst-000005.sst
  meta.Levels[0] = []
  meta.Levels[1] = ["sst-000005.sst"]
  delete sst-000000..sst-000003.sst

(repeat until L1 threshold reached)

  merge L1 files + L2 files → sst-000050.sst
  meta.Levels[1] = []
  meta.Levels[2] = ["sst-000050.sst"]
  strip tombstones if L2 is now bottom
  delete old L1 and L2 files
```

Each level acts as a staging buffer. Data flows downward in waves, getting progressively more compacted, deduplicated, and tombstone-free as it reaches the bottom.

---

## Integration with LSMEngine

The `Compactor` is a standalone component. The `LSMEngine` owns it and calls into it at two moments: after every MemTable threshold crossing (flush), and when the iterator is rebuilt for a scan. Here is how the wiring works.

### LSMEngine struct

```go
type LSMEngine struct {
    mu                sync.RWMutex
    dir               string
    wal               *WAL
    mem               *MemTable
    levels            [][]*SSTableReader  // levels[i][j] = j-th reader at level i
    memTableThreshold int
    meta              *MetaStore
    compactor         *Compactor
}
```

`levels` replaces the old flat `sstables []*SSTableReader`. `levels[0]` is L0 (newest files first), `levels[1]` is L1, and so on. This mirrors `MetaData.Levels` exactly — after every metadata change, `reloadLevels()` rebuilds the reader slice from the metadata snapshot.

### Opening the engine

```go
func OpenLSM(opts LSMOptions) (*LSMEngine, error) {
    meta      := NewMetaStore(opts.Dir)
    nextID, _ := scanDirForNextID(opts.Dir)     // scan disk, not just metadata
    compactor := NewCompactor(dir, meta, nextID, ...)

    engine.reloadLevels()  // open readers from metadata
    engine.wal = OpenWAL(...)
    replayWALIntoMemTable(wal, mem)
}
```

`nextID` is derived by scanning the directory for the highest-numbered `sst-NNNNNN.sst` file, not by reading metadata. This ensures that orphaned SSTable files from crashed compactions are never overwritten — we skip past them even if they don't appear in metadata.

### The flush cycle

```go
func (e *LSMEngine) flushActiveMemTableLocked() error {
    e.mem.Freeze()

    // 1. Write SSTable to disk + update MetaStore — crash-safe
    e.compactor.FlushMemTable(e.mem)

    // 2. Fresh MemTable + truncate WAL
    e.mem = NewMemTable()
    e.wal.Truncate()

    // 3. Reload readers so Get sees the new L0 file
    e.reloadLevels()

    // 4. Compact if any level is over threshold
    e.compactor.MaybeTriggerCompaction()

    // 5. Reload again — compaction may have changed which files exist
    e.reloadLevels()
}
```

Two `reloadLevels()` calls per flush cycle: once after the flush (new L0 file), once after compaction (levels may have merged). Each reload closes all existing `SSTableReader` file handles and reopens them from the current metadata snapshot.

Why not cache open readers across the reload? Simplicity. For M1, correctness over performance. A future optimization would diff the old and new metadata and close only the readers that were removed.

### Get — level-ordered search

```go
func (e *LSMEngine) Get(key []byte) ([]byte, error) {
    // 1. Active MemTable
    if value, found, tombstone := e.mem.Get(key); found { ... }

    // 2. L0 — newest file first (levels[0][0] is the most recent flush)
    for _, r := range e.levels[0] {
        value, found, tombstone, _ := r.Get(key)
        if found { ... }
    }

    // 3. L1, L2, … — non-overlapping within each level
    for _, level := range e.levels[1:] {
        for _, r := range level {
            value, found, tombstone, _ := r.Get(key)
            if found { ... }
        }
    }
}
```

L0 is searched exhaustively because L0 files overlap. Once we hit L1 and below, each level has non-overlapping key ranges, so at most one file per level can hold the key. The bloom filter inside each `SSTableReader` short-circuits most lookups before any disk I/O.

### newMergedIteratorLocked — scan priority order

```go
iters := []storage.Iterator{e.mem.NewIterator()}  // index 0 = highest priority

// L0 newest-first
for _, r := range e.levels[0] { iters = append(iters, r.NewIterator()) }

// L1, L2, …
for _, level := range e.levels[1:] {
    for _, r := range level { iters = append(iters, r.NewIterator()) }
}

return NewDeletedFilterIterator(NewMergeIterator(iters))
```

`MergeIterator` breaks ties by iterator index — lower index wins. So MemTable beats L0, L0 newest beats L0 older, L0 beats L1. This is exactly the LSM freshness order. `DeletedFilterIterator` strips tombstones for user-facing scans.

---

## What this enables

With compaction in place, the LSM engine can now:

1. **Bound read amplification** — L1+ have non-overlapping ranges, so only one file per level needs to be searched for any given key.
2. **Reclaim space** — old versions of overwritten keys are eliminated after compaction.
3. **Fully honor deletes** — tombstones propagate down and are removed at the bottom, making deleted keys truly disappear.
4. **Crash-safe transitions** — every compaction is atomic from the metadata's perspective.

The next step (B.9) wires the `Compactor` into the `LSMEngine`, replacing the current glob-based SSTable discovery with metadata-driven file management.
