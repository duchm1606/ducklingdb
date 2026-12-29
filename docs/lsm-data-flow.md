# LSM Engine - Data Flow

This document describes the data flow through the LSM-tree storage engine
when handling `Put`, `Get`, and `Delete` commands.

## Architecture Overview

```
                  +------------------+
                  |    LSMEngine     |
                  +--------+---------+
                           |
            +--------------+--------------+
            |              |              |
         +--v--+      +---v---+    +-----v------+
         | WAL |      |MemTable|   | SSTable[]  |
         |(disk)|     |(memory)|   |  (disk)    |
         +------+      +-------+    +------------+
```

**Components:**

- **WAL (Write-Ahead Log)**: Append-only file for crash durability. Every
  mutation is written here before touching memory.
- **MemTable**: In-memory skip list that holds the active working set, sorted
  by key. Supports O(log n) lookups and ordered iteration.
- **SSTables**: Immutable sorted files flushed from frozen MemTables. Support
  O(log n) binary-search lookups via an in-memory offset index.

---

## Put(key, value)

```
Client
  |
  v
1. Acquire write lock
  |
  v
2. WAL.Append(Entry{key, value, OpPut})
   - Encode entry (checksum + header + payload)
   - Write to WAL file
   - fsync to disk
   |
   v
3. MemTable.Put(key, value)
   - Skip list search (findPath) to locate insert position
   - If key exists: update value in-place, clear tombstone
   - If key is new: create node with random level, splice into skip list
   - Update size counter
   |
   v
4. maybeFlush()
   - If MemTable.Size() >= threshold (default 4 MiB):
     a. Freeze the active MemTable (reject further writes)
     b. Write frozen MemTable to a new SSTable file via iterator
     c. Open the new SSTable for reads
     d. Replace the active MemTable with a fresh empty one
     e. Truncate the WAL (its data is now durable in the SSTable)
   |
   v
5. Release write lock
```

The WAL write (step 2) happens *before* the MemTable write (step 3). If the
process crashes after WAL.Append but before MemTable.Put, the entry is
recovered on restart by replaying the WAL into a fresh MemTable.

---

## Get(key)

```
Client
  |
  v
1. Acquire read lock
  |
  v
2. MemTable.Get(key)
   - Skip list search (findPath)
   - If found and not tombstone: return value          --> done
   - If found and tombstone: return ErrKeyNotFound     --> done
   - If not found: continue to SSTables
   |
   v
3. Search SSTables (newest to oldest)
   - For each SSTable: binary search over offset index
   - If key found (not tombstone): return value        --> done
   - If key found (tombstone): return ErrKeyNotFound   --> done
   - If not found in any SSTable: return ErrKeyNotFound
   |
   v
4. Release read lock
```

The newest-first search order is critical: a newer tombstone in the MemTable
must shadow an older live value in an SSTable.

---

## Delete(key)

```
Client
  |
  v
1. Acquire write lock
  |
  v
2. WAL.Append(Entry{key, nil, OpDelete})
   - Same durability path as Put
   |
   v
3. MemTable.Delete(key)
   - If key exists: clear value, mark as tombstone
   - If key does not exist: insert a tombstone node anyway
   |
   v
4. maybeFlush() (same as Put)
  |
  v
5. Release write lock
```

Deletes do not remove data immediately. The tombstone marker propagates
through the MemTable and into SSTables during flush. During reads, any
layer that encounters a tombstone treats the key as deleted without
searching older layers.

---

## Startup / Recovery

```
1. Load existing SSTable files from disk (sorted by filename)
2. Open or create the WAL file
3. Replay WAL entries into a fresh MemTable
   - WAL entries represent writes that happened after the last flush
   - Replay stops at the first corrupted or truncated entry
4. Engine is ready for reads and writes
```

---

## Batch Writes

Batch operations collect multiple entries in memory, then commit them
atomically:

```
1. Acquire write lock
2. WAL.WriteAll(entries)       -- single fsync for the entire batch
3. Apply all entries to MemTable
4. maybeFlush()
5. Release write lock
```

This amortizes the fsync cost: N entries pay for 1 disk sync instead of N.
