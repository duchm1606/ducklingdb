# Crash-Safe Metadata Store — The Dual-Slot Pattern

How DucklingDB tracks which SSTable files exist across crashes, using a technique borrowed from firmware update systems.

---

## The problem

After several flushes, the LSM directory might look like this:

```
data/
  wal
  sst-000000.sst
  sst-000001.sst
  sst-000002.sst
```

When the engine starts, it needs to know which SSTables to load. Right now, `loadSSTables` uses `filepath.Glob` to find every `sst-*.sst` file. That works fine for flush — but once compaction is involved, it breaks down.

Compaction produces new SSTables while deleting old ones:

```
Before:  sst-000000.sst + sst-000001.sst  →  merge  →  sst-000003.sst
After delete: sst-000003.sst
```

If the process crashes between "write the new SSTable" and "delete the old ones", `filepath.Glob` on restart finds all four files. Which ones are valid? We don't know. The glob approach has no notion of a transaction boundary.

We need a durable, crash-safe record that says: **"these are the exact files that belong to this engine at this moment."**

---

## The dual-slot pattern

The solution is two slot files: `meta0` and `meta1`. Each holds the same type of data — a snapshot of the engine's file set. The key rules:

1. **One slot is always valid.** We never write to both simultaneously.
2. **Writes target the older slot.** The newer slot stays untouched as a fallback.
3. **The newer valid slot wins on read.** Determined by a monotonically increasing version number.

```
Initial state:
  meta0: { version: 3, levels: [["sst-000003.sst"]] }  ← newer (current truth)
  meta1: { version: 2, levels: [["sst-000000.sst", "sst-000001.sst"]] }  ← older (fallback)

Starting a write (target the older slot = meta1):
  meta0: { version: 3, ... }  ← still untouched
  meta1: [ writing... ]       ← crash here? meta0 still has version 3

Write completes:
  meta0: { version: 3, ... }  ← now the older one
  meta1: { version: 4, levels: [["sst-000003.sst", "sst-000004.sst"]] }  ← new truth
```

A crash at any point during the write leaves `meta0` intact with a valid version 3. On restart, `Load` reads both slots, finds meta0 valid and meta1 corrupt, and returns version 3. The engine picks up exactly where it was before the failed compaction.

---

## Slot format

Each slot file holds:

```
[json_bytes...][crc32: 4 bytes]
```

The last 4 bytes are always the CRC32 checksum of everything before them. This detects partial writes — if the OS wrote only half the JSON before crashing, the checksum won't match and the slot is treated as invalid.

Why JSON? Human-readable, easy to inspect with a text editor, no schema versioning headache for a metadata file that changes rarely.

Why CRC32 and not something stronger? The threat model here is partial writes and bit flips, not adversarial tampering. CRC32 is fast, in the Go standard library (`hash/crc32`), and sufficient.

---

## What MetaData holds

```go
type MetaData struct {
    Version uint64     `json:"version"`
    Levels  [][]string `json:"levels"`
}
```

`Levels[i]` is the list of SSTable filenames at level `i`. Storing filenames (not full paths) keeps metadata portable — the data directory can be moved without invalidating the metadata.

Example on-disk JSON:

```json
{
  "version": 7,
  "levels": [
    ["sst-000005.sst", "sst-000006.sst"],
    ["sst-000003.sst", "sst-000004.sst"],
    ["sst-000000.sst", "sst-000001.sst", "sst-000002.sst"]
  ]
}
```

L0 (`Levels[0]`) may have overlapping key ranges — it receives freshly flushed MemTables directly. L1+ have non-overlapping ranges within each level after compaction.

---

## Save algorithm

```go
func (ms *MetaStore) Save(meta MetaData) error {
    slot0, _ := ms.readSlot(metaSlot0)
    slot1, _ := ms.readSlot(metaSlot1)

    target := metaSlot0
    if slot1.Version < slot0.Version {
        target = metaSlot1
    }

    meta.Version = max(slot0.Version, slot1.Version) + 1
    return ms.writeSlot(target, meta)
}
```

Three steps:
1. Read both slots (errors mean version 0 — the zero value is a safe default)
2. Pick the slot with the lower version as the target
3. Set the new version to `max + 1` and write

The caller doesn't manage version numbers — `Save` always produces a version strictly higher than both existing slots.

---

## Load algorithm

```go
func (ms *MetaStore) Load() (MetaData, error) {
    slot0, err0 := ms.readSlot(metaSlot0)
    slot1, err1 := ms.readSlot(metaSlot1)

    if err0 != nil && err1 != nil {
        return MetaData{}, nil // fresh directory
    }
    if err0 != nil { return slot1, nil }
    if err1 != nil { return slot0, nil }
    if slot1.Version > slot0.Version {
        return slot1, nil
    }
    return slot0, nil
}
```

The priority order:
- Both invalid → empty MetaData (brand new engine, no files yet)
- One invalid → return the valid one
- Both valid → return the higher version

This handles every crash scenario: a crash before the write starts, mid-write, or after write but before the caller acts on it.

---

## Crash scenarios, enumerated

**Scenario 1: Crash before Save is called**

Both slots still hold the previous state. `Load` returns the higher version correctly.

**Scenario 2: Crash inside writeSlot (partial JSON write)**

The target slot has a partial write — its checksum will not match. `readSlot` returns an error for that slot. `Load` falls back to the other slot.

**Scenario 3: Crash after writeSlot completes but before the engine acts**

The new slot is fully written and valid. `Load` returns it. The engine sees the new metadata and continues from that state. Any files referenced in the new metadata were already written before `Save` was called (the caller is responsible for this ordering).

**Scenario 4: Two rapid writes**

```
Save(v4) → writes to slot1 (v4)
Save(v5) → writes to slot0 (v5)
```

After the second save, slot0=v5, slot1=v4. `Load` returns v5. If we crash during the second save, slot0 is corrupt, `Load` returns slot1=v4. We lose the v5 write but land in a consistent state.

---

## What this unlocks

With a crash-safe metadata store, compaction becomes atomic from the engine's perspective:

```
1. Write new merged SSTable(s) to disk
2. Call Save(new metadata listing the merged files)
3. Delete old SSTable files
```

If we crash between steps 1 and 2, old files still exist, metadata still points to them — no data loss.
If we crash between steps 2 and 3, new metadata points to new files which exist — correct. Old files are orphaned but harmless (a startup cleanup can remove them).
If we crash during step 2, metadata falls back to the previous slot — old files still valid.

Every crash scenario leaves the engine in a state it can recover from. That's the guarantee the dual-slot pattern provides.

---

## Implementation walkthrough

### The data structures

```go
type MetaData struct {
    Version uint64     `json:"version"`
    Levels  [][]string `json:"levels"`
}

type MetaStore struct {
    dir string
}
```

`MetaStore` holds only the directory path — no open file handles, no locks. All I/O is done per-call. This keeps the struct simple and avoids state management.

### Slot format traced

`writeSlot("meta0", meta)`:

```
1. json.Marshal(meta)            → data = []byte(`{"version":4,"levels":[...]}`)
2. crc32.ChecksumIEEE(data)      → checksum = 0x1a2b3c4d
3. buf = data + [4d 3c 2b 1a]    ← little-endian checksum appended
4. O_CREATE|O_RDWR|O_TRUNC       ← truncate ensures no leftover bytes from a longer previous write
5. fp.Write(buf)
6. fp.Sync()                     ← fsync: flush OS write buffer to disk
```

The `O_TRUNC` is critical — without it, if the new write is shorter than the previous content, leftover bytes from the old data would corrupt the new slot.

`readSlot("meta0")`:

```
1. os.ReadFile(path)             → buf = entire file contents
2. data = buf[:len(buf)-4]       → everything except last 4 bytes
3. stored = buf[len(buf)-4:]     → the 4-byte checksum
4. computed = crc32.ChecksumIEEE(data)
5. if stored != computed → error (corrupt or partial write)
6. json.Unmarshal(data, &meta)
7. return meta
```

### Version selection in Save

```
slot0.Version = 3 (higher)
slot1.Version = 2 (lower)  ← target

new version = max(3, 2) + 1 = 4
write version 4 to slot1

result:
  meta0: version 3
  meta1: version 4  ← new truth
```

Next save: slot0 (version 3) is now lower → target. Writes alternate between slots naturally.

### Version selection in Load

```
slot0: version 3, valid
slot1: version 4, valid
→ return slot1 (higher version wins)

slot0: version 3, valid
slot1: corrupt
→ return slot0 (only valid option)

slot0: corrupt
slot1: corrupt
→ return empty MetaData{} (fresh start, no error)
```

The `_ =` error discards in `Save` are intentional: an invalid slot (missing file on first boot, or corrupted) simply reads as `MetaData{Version: 0}`, which is the lowest possible version and will always be overwritten. Errors only matter in `Load`, where we need to distinguish "valid but old" from "corrupt".
