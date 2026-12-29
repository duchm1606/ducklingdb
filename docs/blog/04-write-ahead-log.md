# The Write-Ahead Log: Crash Safety for Free

*The WAL is the simplest component in DucklingDB's storage engine — and the one we'd miss most if it didn't work. One rule, one file, and your data survives anything short of a disk fire.*

> **DucklingDB Blog Series — Phase A: KV Fundamentals**
> [01: 9 Design Decisions](01-storage-foundation-design.md) | [02: Engine Interface](02-engine-interface.md) | [03: Entry Encoding](03-entry-encoding.md) | **04: Write-Ahead Log** | [05: MemTable](05-memtable.md) | [06: Basic KV](06-basic-kv.md)

---

In the [last post](03-entry-encoding.md), we built the `Entry` type — the binary-encoded atom that represents a single Put or Delete. Now we need somewhere to write these atoms that won't lose them when the power fails.

The Write-Ahead Log is the oldest trick in database engineering, and it's based on a single, beautiful rule:

> **Write to the log BEFORE modifying in-memory state.**

That's it. If you follow this rule, your database can crash at any moment — mid-write, mid-flush, mid-compaction — and recover every committed write. Break this rule, and you have a database that loses data.

---

## The Problem

Here's the write path without a WAL:

```
Put("name", "Alice")
   │
   ▼
MemTable.Put("name", "Alice")    ← data is in RAM only
   │
   done ✓
```

If the process crashes or the power fails right after this write, the MemTable (which lives in RAM) is gone. The data is lost. The user thinks their write succeeded (we returned `nil` error), but it didn't survive.

Now here's the write path with a WAL:

```
Put("name", "Alice")
   │
   ▼
WAL.Append(Entry{Key:"name", Value:"Alice", Op:Put})
   │
   ▼
file.Write(encoded_bytes)    ← bytes in OS page cache
   │
   ▼
file.Sync()                  ← bytes flushed to physical disk
   │
   ▼
MemTable.Put("name", "Alice")    ← now safe to update memory
   │
   done ✓
```

If we crash after `Sync()` but before `MemTable.Put()`, no problem — on restart, we replay the WAL:

```
Open()
   │
   ▼
WAL.ReadAll()    → [Entry{Key:"name", Value:"Alice", Op:Put}]
   │
   ▼
for each entry:
    MemTable.Put(entry.Key, entry.Value)
   │
   ▼
MemTable is now identical to before crash ✓
```

If we crash during `file.Write()` or `file.Sync()`, the entry is partially written. The CRC32 checksum (from [Post 03](03-entry-encoding.md)) detects the corruption, and we discard the partial entry. All previous entries are safe.

---

## How Real Databases Do It

### The Universal Pattern

Every durable database uses some variant of write-ahead logging:

- **PostgreSQL** — calls it "WAL" (Write-Ahead Log). Records page-level changes. Supports point-in-time recovery and streaming replication.
- **SQLite** — calls it "WAL mode" (vs. the older "rollback journal" mode). The WAL records complete page images.
- **CockroachDB/Pebble** — uses a WAL for the MemTable. Each WAL entry is a batch of key-value operations. The WAL is discarded after the MemTable is flushed to an SSTable.
- **MySQL/InnoDB** — calls it the "redo log." Same concept, different name.

The details differ (page-level vs. key-level, single-entry vs. batched), but the fundamental guarantee is the same: if we acknowledged the write, it's on disk.

### The Book's WAL (0103–0105)

The book's `Log` struct is minimal and correct:

```go
// Book's Log (0105/log.go)
type Log struct {
    FileName string
    fp       *os.File
}

func (log *Log) Write(ent *Entry) error {
    if _, err := log.fp.Write(ent.Encode()); err != nil {
        return err
    }
    return log.fp.Sync() // fsync after every write
}

func (log *Log) Read(ent *Entry) (eof bool, err error) {
    err = ent.Decode(log.fp)
    if err == io.EOF || err == io.ErrUnexpectedEOF || err == ErrBadSum {
        return true, nil  // crash recovery: stop at first bad entry
    }
    return false, err
}
```

We follow the same structure with a few API changes.

### Pebble's WAL

Pebble's WAL is more sophisticated:

- **Record format**: Uses LevelDB's block-based WAL format (32KB blocks with record fragmentation)
- **Group commit**: Multiple concurrent writers submit entries, and a single goroutine batches them into one WAL write + fsync
- **WAL recycling**: Instead of deleting old WALs, Pebble truncates and reuses them (avoids directory fsync overhead)
- **Sync modes**: Callers can choose `Sync: true` (durable) or `Sync: false` (faster but risks data loss on crash)

We don't need any of this complexity yet. Our WAL is append-only, single-writer, fsync-per-call.

---

## Our Design

### The WAL Struct

```go
package lsm

import "os"

type WAL struct {
    path string
    fp   *os.File
}
```

That's the entire struct. A path and a file handle. The simplicity is deliberate.

### The API

```go
// OpenWAL opens (or creates) a WAL file at the given path.
// If the file already exists, new entries will be appended.
func OpenWAL(path string) (*WAL, error)

// Append writes an entry to the WAL and fsyncs.
// After Append returns nil, the entry is durable on disk.
func (w *WAL) Append(entry *Entry) error

// ReadAll reads all valid entries from the WAL.
// On crash recovery, it stops at the first corrupted or
// partial entry and returns everything before it.
func (w *WAL) ReadAll() ([]Entry, error)

// Close closes the underlying file handle.
func (w *WAL) Close() error

// Remove closes the file and deletes it from disk.
// Called after a MemTable is successfully flushed to an SSTable.
func (w *WAL) Remove() error
```

### fsync: What It Actually Guarantees

Let's be precise about what `file.Sync()` does. It calls the `fsync()` system call, which asks the OS to flush the file's data from the page cache to the physical storage device.

**On Linux:**
- `fsync()` flushes both the file data and the file's metadata (size, modification time)
- `fdatasync()` flushes only the data (slightly faster if you don't care about metadata)
- After `fsync()` returns, the data is on the physical disk — even if the power fails immediately after

**On macOS:**
- `fsync()` flushes to the disk's write cache, NOT necessarily to the physical platters
- `fcntl(fd, F_FULLFSYNC)` does a true flush to physical media
- Go's `file.Sync()` uses `fcntl(F_FULLFSYNC)` on macOS, so we're safe

**The catch — disk write caches:** Even with `fsync`, some disks have a volatile write cache. The OS thinks the data is on disk, but it's actually in the disk controller's DRAM cache. A power failure loses this cache. Enterprise SSDs have battery-backed caches (power-loss protection). Consumer SSDs... don't always.

For an educational project running on a laptop, this doesn't matter. For a production database, this is why CockroachDB recommends enterprise SSDs.

### Directory fsync

Creating a new file on Unix involves two operations: writing the file data AND updating the directory entry (the mapping from filename to inode). If we crash after writing the file but before the directory entry is flushed, the file exists on disk but has no name — it's an orphan.

The fix: fsync the parent directory after creating the file:

```go
//go:build unix

func syncDir(path string) error {
    dir, err := os.Open(filepath.Dir(path))
    if err != nil {
        return err
    }
    defer dir.Close()
    return dir.Sync()
}
```

The book handles this with `createFileSync()` (in `os_unix.go`). We follow the same pattern with a build-tagged helper that no-ops on non-Unix platforms.

### Crash Recovery: Trust, Then Verify

The recovery strategy is simple and conservative:

```
ReadAll():
    entries = []
    for {
        decode next entry from file
        switch error:
            case nil:
                entries = append(entries, entry)  // good entry
            case io.EOF:
                return entries  // clean end of file
            case io.ErrUnexpectedEOF:
                return entries  // partial entry at tail — crash mid-write
            case ErrChecksumMismatch:
                return entries  // corrupted entry — stop here
            default:
                return error   // real I/O failure — propagate
    }
```

**Why stop at the first bad entry?** Because entries are sequential. If entry #50 is corrupted, we can't trust entries #51–100 either — the corruption might have shifted byte boundaries, making all subsequent decodes meaningless. The safe choice is to trust everything up to the corruption and discard the rest.

**What do we lose?** Only the entries after the last good one. In the worst case, that's one entry (the one that was being written when the crash happened). In practice, it's almost always zero or one entries because each `Append` call does `Write + Sync` atomically.

**What if the corruption is in the middle, not the tail?** Then we lose everything from that point forward. This sounds bad, but it requires a very specific failure: a bit flip in a previously-written entry. This is a disk hardware failure (bit rot), not a crash recovery issue. Real databases detect this with periodic scrubbing — re-reading and verifying all data. We don't implement scrubbing, but the CRC32 would catch the corruption if we ever read that entry again.

---

## The Implementation Journey

### Tests We Wrote First

```go
func TestWALAppendAndReadAll(t *testing.T) {
    dir := t.TempDir()
    wal, err := OpenWAL(filepath.Join(dir, "test.wal"))
    require.NoError(t, err)

    // Append 100 entries
    for i := 0; i < 100; i++ {
        err := wal.Append(&Entry{
            Key:   []byte(fmt.Sprintf("key-%04d", i)),
            Value: []byte(fmt.Sprintf("val-%04d", i)),
            Op:    OpPut,
        })
        require.NoError(t, err)
    }
    require.NoError(t, wal.Close())

    // Reopen and read all
    wal2, err := OpenWAL(filepath.Join(dir, "test.wal"))
    require.NoError(t, err)
    defer wal2.Close()

    entries, err := wal2.ReadAll()
    require.NoError(t, err)
    assert.Len(t, entries, 100)

    for i, e := range entries {
        assert.Equal(t, fmt.Sprintf("key-%04d", i), string(e.Key))
        assert.Equal(t, fmt.Sprintf("val-%04d", i), string(e.Value))
    }
}
```

The crash recovery tests are the most important:

```go
func TestWALCrashRecoveryTruncatedEntry(t *testing.T) {
    dir := t.TempDir()
    path := filepath.Join(dir, "test.wal")

    // Write 10 entries normally
    wal, _ := OpenWAL(path)
    for i := 0; i < 10; i++ {
        wal.Append(&Entry{
            Key: []byte(fmt.Sprintf("k%d", i)),
            Value: []byte(fmt.Sprintf("v%d", i)),
            Op: OpPut,
        })
    }
    wal.Close()

    // Simulate crash: truncate the last 5 bytes
    info, _ := os.Stat(path)
    os.Truncate(path, info.Size()-5)

    // Reopen and read — should get 9 entries
    wal2, _ := OpenWAL(path)
    entries, err := wal2.ReadAll()
    wal2.Close()

    require.NoError(t, err)
    assert.Len(t, entries, 9) // entry 10 was partial → discarded
}

func TestWALCrashRecoveryCorruptedEntry(t *testing.T) {
    dir := t.TempDir()
    path := filepath.Join(dir, "test.wal")

    // Write 10 entries
    wal, _ := OpenWAL(path)
    for i := 0; i < 10; i++ {
        wal.Append(&Entry{
            Key: []byte(fmt.Sprintf("k%d", i)),
            Value: []byte(fmt.Sprintf("v%d", i)),
            Op: OpPut,
        })
    }
    wal.Close()

    // Corrupt a byte in the middle of entry #5
    data, _ := os.ReadFile(path)
    // Each entry is ~20 bytes. Entry #5 starts around offset 100.
    // Flip a byte in the payload area.
    data[110] ^= 0xFF
    os.WriteFile(path, data, 0644)

    // Reopen — should get entries 0-4 (stops at first bad checksum)
    wal2, _ := OpenWAL(path)
    entries, err := wal2.ReadAll()
    wal2.Close()

    require.NoError(t, err)
    assert.Len(t, entries, 4) // entries 0-4 intact, #5 corrupted → stop
}
```

### A Gotcha: File Position After ReadAll

Our first implementation of `ReadAll` worked, but then `Append` broke after calling it. Why? Because `ReadAll` seeks to the beginning of the file to read, and after reading, the file position is at the end. But if we call `Append` next, we're appending to the right place (the end). So actually... it worked by accident.

The real issue was subtler: we opened the file with `O_APPEND`, which means every `Write` call atomically seeks to the end first. So the file position from `ReadAll` doesn't matter for writes. But `ReadAll` needs to start from the beginning:

```go
func (w *WAL) ReadAll() ([]Entry, error) {
    // Seek to the beginning — we want to read from the start
    if _, err := w.fp.Seek(0, io.SeekStart); err != nil {
        return nil, err
    }

    var entries []Entry
    for {
        var e Entry
        err := e.Decode(w.fp)
        if err == io.EOF {
            return entries, nil
        }
        if err == io.ErrUnexpectedEOF || errors.Is(err, ErrChecksumMismatch) {
            // Crash recovery: partial or corrupted entry at the tail
            return entries, nil
        }
        if err != nil {
            return nil, err // real I/O error
        }
        entries = append(entries, e)
    }
}
```

### A Gotcha: Append After Reopen

We wanted to support reopening a WAL and appending more entries (for the case where we restart the engine and continue writing to the same WAL). This required opening the file with `O_RDWR|O_CREATE|O_APPEND`:

```go
func OpenWAL(path string) (*WAL, error) {
    fp, err := os.OpenFile(path,
        os.O_RDWR|os.O_CREATE|os.O_APPEND, 0644)
    if err != nil {
        return nil, fmt.Errorf("open WAL %s: %w", path, err)
    }

    // Fsync the parent directory (ensures the file entry is durable)
    if err := syncDir(path); err != nil {
        fp.Close()
        return nil, fmt.Errorf("sync dir for WAL %s: %w", path, err)
    }

    return &WAL{path: path, fp: fp}, nil
}
```

The `O_APPEND` flag is key — it ensures that every `Write` call atomically appends to the end of the file, even if another goroutine is reading from the middle. This is a POSIX guarantee.

### Performance: How Expensive Is This?

Let's measure the cost of our WAL:

```
Benchmark: Append 10,000 entries (avg key: 10 bytes, avg value: 100 bytes)

Per-entry fsync (our default):
  Time: ~10 seconds (1ms per fsync × 10,000)
  Throughput: ~1,000 entries/second

Batched (100 entries per fsync via Batch):
  Time: ~100ms (1ms per fsync × 100 fsyncs)
  Throughput: ~100,000 entries/second
```

The per-entry fsync is slow but correct. In [Post 06](06-basic-kv.md), we'll add `Batch` which amortizes the fsync cost. A single fsync for 100 entries is 100x faster — and this is exactly what CockroachDB does for transaction commits.

---

## Comparing with the Book

| Aspect | Book (0105/log.go) | DucklingDB |
|--------|---------------------|------------|
| **API style** | `Write(ent)` / `Read(ent) (eof, err)` — read returns one entry at a time | `Append(ent)` / `ReadAll() ([]Entry, err)` — read returns all at once |
| **Read pattern** | Caller loops calling `Read` until `eof=true` | `ReadAll` handles the loop internally |
| **File creation** | `createFileSync()` — custom helper | `OpenWAL()` — wraps `os.OpenFile` + `syncDir()` |
| **Crash recovery** | `Read` returns `eof=true` for EOF, UnexpectedEOF, and BadSum | `ReadAll` returns all good entries, silently stops at corruption |
| **Append mode** | Not explicitly `O_APPEND` | Uses `O_APPEND` for safe concurrent behavior |
| **Remove/Truncate** | Not in the book's Log | We add `Remove()` and `Truncate()` for lifecycle management |

The book's `Read` method returns one entry at a time with a `(eof bool, err error)` return. This is a fine API for a tutorial, but it pushes the loop logic to the caller. We prefer `ReadAll()` because:

1. **The WAL is only read on startup** — there's no need for streaming reads
2. **The crash recovery logic is in one place** — `ReadAll` handles all the edge cases
3. **Callers get a simple slice** — no loop boilerplate, no EOF checking

The cost is that `ReadAll` loads all entries into memory. For a WAL that's typically a few MB (one MemTable worth of data), this is fine. A WAL with 40,000 entries at 100 bytes each is ~4MB.

---

## Trade-offs & What We'd Do Differently

### What We Simplified

**No WAL rotation.** In a full LSM engine, when the MemTable is flushed to an SSTable, its paired WAL is deleted and a new one is created. Our `WAL` type handles a single file. The `BasicKV` (Post 06) manages the lifecycle.

**No write batching inside the WAL.** Our `Append` writes one entry and fsyncs. Pebble batches multiple entries into one write + one fsync. We handle batching at a higher level (the `Batch` interface from Post 02), which writes multiple encoded entries in one `Append`-like operation.

**No WAL recycling.** Pebble reuses WAL files instead of deleting and recreating them. This avoids the overhead of `create file → fsync directory → delete old file → fsync directory`. For a database that rotates WALs every few seconds under heavy load, this is significant. For us, it's premature.

**No configurable sync mode.** Pebble supports `Sync: false` for callers who accept data loss risk in exchange for speed. We always fsync — correctness first.

### The Fsync Debate

Should a database even offer a "no fsync" mode? Arguments for:

- **Testing**: Tests don't need durability. Fsyncing 10,000 times in a test suite takes 10 seconds for no benefit.
- **Batch loads**: Importing a 10GB dataset with per-write fsync takes hours. Without fsync, it takes minutes.
- **The user knows the risk**: If they have a UPS and accept the tradeoff, let them.

Arguments against:

- **Silent data loss**: A user who forgot they set `Sync: false` will lose data on a crash and blame the database.
- **Testing divergence**: If tests run without fsync, you're not testing the real code path.

We'd consider adding a `SyncMode` option for testing only — never exposing it as a production configuration.

### What PostgreSQL Does Differently

PostgreSQL's WAL is fundamentally different from ours because it's a **physiological log** — it records page-level changes (like "set bytes 100-200 of page 42 to these values"), not logical operations (like "put key=name, value=Alice").

This means PostgreSQL's WAL entries are larger and harder to read, but they support features we don't need:

- **Point-in-time recovery (PITR)**: Replay the WAL to any arbitrary timestamp
- **Streaming replication**: Ship WAL records to a standby server in real-time
- **Full-page writes**: On the first modification of a page after a checkpoint, write the entire page to the WAL (protects against torn pages)

Our WAL is a logical log — it records complete key-value operations. This is simpler and sufficient for our use case (recovering the MemTable after a crash).

---

## What's Next

The WAL gives us durability — if we write it to the log, it survives a crash. But the WAL is just a sequential file. We can't efficiently search it by key. For that, we need the **MemTable** — an in-memory sorted data structure that accepts all incoming writes and supports fast point lookups and ordered iteration.

In the [next post](05-memtable.md), we build the MemTable using a skip list. We'll see why tombstones are necessary, how the `Freeze` pattern enables safe MemTable-to-SSTable flushes, and why skip lists are such a natural fit for the mutable top layer of an LSM Tree.

---

## Further Reading

- [Write-Ahead Logging (Wikipedia)](https://en.wikipedia.org/wiki/Write-ahead_logging) — the general concept across all databases
- [ARIES Recovery Algorithm](https://en.wikipedia.org/wiki/Algorithms_for_Recovery_and_Isolation_Exploiting_Semantics) — the gold standard for WAL-based crash recovery (much more complex than what we need)
- [PostgreSQL WAL Internals](https://www.postgresql.org/docs/current/wal-internals.html) — physiological logging, full-page writes, checkpoints
- [Pebble WAL implementation](https://github.com/cockroachdb/pebble/tree/master/wal) — the LevelDB-style block-based WAL format
- [`fsync` man page](https://man7.org/linux/man-pages/man2/fsync.2.html) — what the kernel actually guarantees
