# Binary Encoding: The Atoms of a Database

*Every write to DucklingDB's WAL, every entry in the MemTable, every record in an SSTable — they all start as the same 13-byte header followed by a key and a value. Get this wrong, and nothing above works.*

> **DucklingDB Blog Series — Phase A: KV Fundamentals**
> [01: 9 Design Decisions](01-storage-foundation-design.md) | [02: Engine Interface](02-engine-interface.md) | **03: Entry Encoding** | [04: Write-Ahead Log](04-write-ahead-log.md) | [05: MemTable](05-memtable.md) | [06: Basic KV](06-basic-kv.md)

---

In the [last post](02-engine-interface.md), we defined the `Engine` interface — the contract that all upper layers depend on. Now we need to build the first concrete piece: the `Entry` type, the atomic unit of data that flows through the entire storage engine.

Every operation in a database — every `Put`, every `Delete` — must eventually become bytes on disk. The encoding format determines how fast we can write, how reliably we can detect corruption, and how much space we waste. Getting this right is non-negotiable.

---

## The Problem

When a user calls `engine.Put([]byte("name"), []byte("Alice"))`, we need to:

1. Write it to the WAL (a file on disk) so it survives a crash
2. Store it in the MemTable (in memory) for fast reads
3. Eventually flush it to an SSTable (a sorted file on disk)

All three of these need a way to represent "key X has value Y" or "key X was deleted" as a sequence of bytes. We need an encoding format.

**What happens without checksums?** Imagine the power fails mid-write. The WAL now contains a half-written entry — maybe the key is complete but the value is truncated, or the length field says 1000 bytes but only 200 were written. Without a checksum, we'd try to decode this garbage and get corrupted data. Silent data corruption is the worst kind of bug in a database — it's undetectable until a user reads the wrong value months later.

---

## How Real Databases Do It

### Why Not JSON?

```json
{"op": "put", "key": "bmFtZQ==", "value": "QWxpY2U="}
```

JSON is human-readable, which is nice. But:
- **Overhead**: The field names (`"op"`, `"key"`, `"value"`) are repeated in every entry. Our binary format uses 13 bytes of header. A JSON entry for the same data would be ~80+ bytes.
- **Parsing cost**: JSON parsing allocates strings, does Unicode handling, and creates map structures. Binary decoding is a few `binary.LittleEndian.Uint32` calls.
- **No built-in integrity**: JSON has no checksums. You'd need to add one as a wrapper.

For a WAL that might process millions of entries, this overhead adds up.

### Why Not Protocol Buffers?

Protobuf is a reasonable choice for RPC messages (and we'll use it for Raft messages in M3). But for WAL entries:
- **Variable-length encoding overhead**: Protobuf uses varint encoding for field tags and lengths. For small keys, this adds per-field overhead.
- **Schema dependency**: You need a `.proto` file, code generation, and the protobuf runtime. For a 13-byte fixed header, that's a lot of machinery.
- **No CRC32 by default**: You'd still need to add your own checksum layer.

CockroachDB uses protobuf for its batch representation but has a custom binary format for the WAL record headers.

### What the Book Does

The book (step 0102–0104) defines an `Entry` struct:

```go
// Book's Entry (0105/kv_entry.go)
type Entry struct {
    key     []byte   // unexported
    val     []byte   // unexported
    deleted bool     // boolean flag
}
```

The binary layout is: `[CRC32: 4B][KeyLen: 4B][ValLen: 4B][Deleted: 1B][Key: N][Value: M]`

This is exactly the right approach — a fixed-size header with a trailing variable-length payload, checksummed for integrity. We follow the same layout with two changes.

---

## Our Design

### The Entry Struct

```go
package lsm

const (
    OpPut    uint8 = 0x00
    OpDelete uint8 = 0x01
)

const entryHeaderSize = 13 // 4 (CRC32) + 4 (KeyLen) + 4 (ValLen) + 1 (Op)

// Entry is the atomic unit of data in the storage engine.
// Every write (put or delete) is encoded as an Entry before
// being appended to the WAL or stored in a MemTable.
type Entry struct {
    Key   []byte // the key being written or deleted
    Value []byte // the value (empty for deletes)
    Op    uint8  // OpPut or OpDelete
}
```

### Two Changes from the Book

**Change 1: Exported fields.** The book uses unexported fields (`key`, `val`, `deleted`). We use exported fields (`Key`, `Value`, `Op`) because the `Entry` type is used by the WAL, MemTable, BasicKV, and batch writer — all different files in the same package, but the explicitness helps readability. In Go, types within the same package can access unexported fields, so this is a style choice. We prefer clarity.

**Change 2: `Op uint8` instead of `deleted bool`.** The book uses a boolean `deleted` flag. We use an `Op` byte. Why?

- **Extensibility**: A boolean gives us two states. A byte gives us 256. If we ever need a third operation (e.g., `OpMerge` for read-modify-write, which RocksDB supports), we don't need to change the encoding format.
- **Explicitness**: `Op: OpDelete` is clearer than `deleted: true` when reading code. There's no ambiguity about what a "non-deleted entry with a nil value" means.
- **Binary layout**: A boolean and a uint8 are both 1 byte on the wire. Zero cost difference.

### Binary Layout

```
┌──────────────┬──────────────┬──────────────┬──────┬──────────────┬────────────────┐
│   Checksum   │   Key Len    │  Value Len   │  Op  │     Key      │     Value      │
│   4 bytes    │   4 bytes    │   4 bytes    │ 1 B  │  KeyLen B    │  ValLen B      │
│   CRC32-IEEE │   uint32 LE  │  uint32 LE   │      │              │                │
│              │              │              │      │              │                │
│  offset: 0   │  offset: 4   │  offset: 8   │ 12   │     13       │  13 + KeyLen   │
└──────────────┴──────────────┴──────────────┴──────┴──────────────┴────────────────┘
 ◄─ checksum ─►◄──────────── checksum covers everything here ─────────────────────►
```

**Total size**: `13 + len(Key) + len(Value)` bytes.

The checksum at offset 0 covers bytes `[4:]` — everything after itself. This is the same scheme the book uses, and it's standard practice. You can't include the checksum in its own computation (that's a chicken-and-egg problem), so you compute it over the payload and store it at the front.

### Encoding

```go
import (
    "encoding/binary"
    "hash/crc32"
)

func (e *Entry) Encode() []byte {
    size := entryHeaderSize + len(e.Key) + len(e.Value)
    buf := make([]byte, size)

    // Write header fields (leaving checksum at [0:4] for last)
    binary.LittleEndian.PutUint32(buf[4:8], uint32(len(e.Key)))
    binary.LittleEndian.PutUint32(buf[8:12], uint32(len(e.Value)))
    buf[12] = e.Op

    // Write payload
    copy(buf[13:], e.Key)
    copy(buf[13+len(e.Key):], e.Value)

    // Compute checksum over everything after [0:4]
    binary.LittleEndian.PutUint32(buf[0:4], crc32.ChecksumIEEE(buf[4:]))

    return buf
}
```

One allocation, one checksum computation, done. The encoding is deterministic — the same `Entry` always produces the same bytes.

### Decoding

Decoding is more interesting because it reads from an `io.Reader` — the WAL calls `Decode` repeatedly on the same file handle to read entries sequentially:

```go
import (
    "errors"
    "io"
)

var ErrChecksumMismatch = errors.New("entry checksum mismatch")

func (e *Entry) Decode(r io.Reader) error {
    // Step 1: Read the fixed-size header
    var header [entryHeaderSize]byte
    if _, err := io.ReadFull(r, header[:]); err != nil {
        return err // io.EOF = clean end; io.ErrUnexpectedEOF = partial header
    }

    storedCRC := binary.LittleEndian.Uint32(header[0:4])
    klen := binary.LittleEndian.Uint32(header[4:8])
    vlen := binary.LittleEndian.Uint32(header[8:12])
    op := header[12]

    // Step 2: Read the variable-size payload
    payload := make([]byte, int(klen)+int(vlen))
    if _, err := io.ReadFull(r, payload); err != nil {
        return err // io.ErrUnexpectedEOF = partial payload (crash)
    }

    // Step 3: Verify checksum
    h := crc32.NewIEEE()
    h.Write(header[4:])  // header minus the checksum itself
    h.Write(payload)
    if h.Sum32() != storedCRC {
        return ErrChecksumMismatch
    }

    // Step 4: Populate the Entry
    e.Key = payload[:klen]
    e.Value = payload[klen:]
    e.Op = op
    return nil
}
```

**Why `io.ReadFull` instead of `r.Read`?** A single `Read` call might return fewer bytes than requested (e.g., if the OS delivers data in chunks). `io.ReadFull` keeps reading until it gets exactly `n` bytes or hits an error. This is critical for correctness — a partial read of the header would misinterpret the length fields.

### Error Semantics

The `Decode` method returns different errors for different failure modes. The WAL uses these to implement crash recovery:

| Situation | Error returned | WAL behavior |
|-----------|---------------|--------------|
| Clean end of file | `io.EOF` | Stop reading — all entries recovered |
| Partial header (crash mid-write) | `io.ErrUnexpectedEOF` | Stop reading — discard partial entry |
| Partial payload (crash mid-write) | `io.ErrUnexpectedEOF` | Stop reading — discard partial entry |
| Bit flip in stored data | `ErrChecksumMismatch` | Stop reading — discard this and all following entries |
| Disk I/O failure | OS-level error | Propagate — this is a real problem |

This error taxonomy is the same as the book's approach: `io.EOF`, `io.ErrUnexpectedEOF`, and `ErrBadSum` all mean "stop reading and return what you have." Any other error is a genuine I/O failure.

---

## The Implementation Journey

### Tests We Wrote First

Following TDD, we wrote the test cases before the implementation:

```go
func TestEntryRoundTrip(t *testing.T) {
    original := &Entry{
        Key:   []byte("user:alice"),
        Value: []byte("wonderland"),
        Op:    OpPut,
    }
    encoded := original.Encode()

    decoded := &Entry{}
    err := decoded.Decode(bytes.NewReader(encoded))
    require.NoError(t, err)
    assert.Equal(t, original.Key, decoded.Key)
    assert.Equal(t, original.Value, decoded.Value)
    assert.Equal(t, original.Op, decoded.Op)
}
```

The full test suite covers:

1. **Round-trip for Put** — encode a Put entry, decode it, verify all fields match
2. **Round-trip for Delete** — encode a Delete entry (empty Value), decode, verify
3. **Empty key** — edge case: key is `[]byte{}`, value is non-empty
4. **Large payload** — 1MB key + 1MB value, verify round-trip
5. **Corrupted checksum** — flip one bit in the payload, verify `ErrChecksumMismatch`
6. **Partial header** — provide only 5 bytes, verify `io.ErrUnexpectedEOF`
7. **Clean EOF** — provide 0 bytes (empty reader), verify `io.EOF`
8. **Sequential decode** — encode 100 entries into one buffer, decode all 100 sequentially

### A Gotcha: The CRC32 Scope

We initially computed the CRC32 over just the payload (`key + value`), not the header fields. This meant a corrupted `Op` byte or length field wouldn't be detected. The fix was obvious once we wrote the corruption test:

```go
func TestEntryDecodeCorruptedOp(t *testing.T) {
    original := &Entry{Key: []byte("k"), Value: []byte("v"), Op: OpPut}
    encoded := original.Encode()

    // Flip the Op byte (offset 12)
    encoded[12] ^= 0xFF

    decoded := &Entry{}
    err := decoded.Decode(bytes.NewReader(encoded))
    assert.ErrorIs(t, err, ErrChecksumMismatch) // must catch this!
}
```

The CRC32 must cover `header[4:]` (everything after the checksum itself), not just the key/value payload. This matches the book's implementation.

### A Gotcha: Little-Endian Consistency

We briefly considered big-endian for the length fields (it's "network byte order" and arguably more natural). But the book uses little-endian, CockroachDB's WAL uses little-endian on x86, and `encoding/binary.LittleEndian` is marginally faster on little-endian architectures (no byte swapping needed). We went with little-endian everywhere for consistency.

### What CRC32 Catches and Doesn't

CRC32-IEEE is a 32-bit checksum. It catches:

- **Single bit flips** — guaranteed. CRC32 detects any single-bit error.
- **Burst errors up to 32 bits** — guaranteed.
- **Random multi-bit errors** — detected with probability `1 - 2^(-32)` ≈ 99.99999998%.

What it does NOT catch:

- **Intentional tampering** — CRC32 is not cryptographic. An attacker can craft data that matches any desired CRC32.
- **Specific multi-bit patterns** — some error patterns can produce the same CRC32 (collision). With 32 bits, the birthday bound is ~65,000 entries before a 50% collision probability among *random* checksums.

For crash detection (our use case), CRC32 is more than sufficient. We're not protecting against malicious actors — we're detecting truncated writes and bit flips from power failures. PostgreSQL, SQLite, and the book all use CRC32 for the same purpose.

A production database might use CRC32-C (Castagnani) instead of CRC32-IEEE because x86 CPUs have a hardware instruction (`crc32` / `SSE 4.2`) that makes CRC32-C ~10x faster. Go's `hash/crc32` package supports this via `crc32.MakeTable(crc32.Castagnani)`. We stick with IEEE for simplicity — the performance difference doesn't matter at our scale.

---

## Comparing with the Book

Let's put the book's `Entry` (step 0105) side by side with ours:

```go
// Book (0105/kv_entry.go)                    // DucklingDB (internal/storage/lsm/entry.go)
type Entry struct {                            type Entry struct {
    key     []byte    // unexported                Key   []byte  // exported
    val     []byte    // unexported                Value []byte  // exported
    deleted bool      // boolean                   Op    uint8   // enum byte
}                                              }
```

The encoding logic is nearly identical — both produce the same binary layout. The differences are cosmetic (field names, exported vs. unexported) and one semantic change (boolean → enum). We kept the book's CRC32 placement and scope exactly as-is because it's correct and well-tested.

The book's `Encode` is slightly more compact — it skips writing `vlen` when `deleted` is true (since the value is empty). We always write `vlen` even for deletes (it's just 0). This wastes 4 bytes per delete entry but keeps the format uniform — every entry has the same header structure regardless of operation type.

---

## Trade-offs & What We'd Do Differently

### What We Simplified

**Fixed 4-byte lengths.** Our key and value lengths are `uint32` (4 bytes each), limiting keys and values to ~4GB. This is wildly generous — CockroachDB limits values to 64MB. We could use 2-byte lengths (max 64KB) to save 4 bytes per entry, but the savings are tiny and the limit might bite us.

**No entry type versioning.** If we ever change the binary format, old entries can't be decoded by new code. A production WAL would include a format version byte. For an educational project where we control all the data, this isn't a concern.

**No compression.** Each entry stores the full key. In an MVCC database, consecutive entries often share long key prefixes (`/table/42/row/1@t=...`, `/table/42/row/2@t=...`). Prefix compression could save 50-80% of key storage. We'll add this at the SSTable block level (Phase B.6), not at the entry level.

### What Production Databases Do

**RocksDB** uses a different WAL record format — records are grouped into 32KB blocks, each block has a header with a type field (full record, first fragment, middle fragment, last fragment). This allows records larger than 32KB to span multiple blocks and enables efficient crash recovery (skip to the next block boundary).

**Pebble** extends RocksDB's format with recycled WAL files — instead of deleting and recreating WAL files, it truncates and reuses them, avoiding the overhead of file creation and directory fsync.

**PostgreSQL** uses a completely different approach — its WAL records include a resource manager ID, transaction ID, and page-level information because PostgreSQL's WAL is a physiological log (it records page-level changes, not key-value operations).

Our format is closest to the book's and to a simplified version of RocksDB's individual record encoding. It's simple, correct, and sufficient for everything through Phase B.

---

## What's Next

We have the atomic unit of data. Now we need a place to put it — a durable, append-only file that survives crashes.

In the [next post](04-write-ahead-log.md), we build the **Write-Ahead Log** — the component that gives us crash safety. The rule is simple: write to the log *before* modifying any in-memory state. If we crash, replay the log and we're back to where we were.

---

## Further Reading

- [CRC32 Wikipedia](https://en.wikipedia.org/wiki/Cyclic_redundancy_check) — the math behind polynomial division checksums
- [RocksDB WAL format](https://github.com/facebook/rocksdb/wiki/Write-Ahead-Log-File-Format) — the block-based record format
- [Go `encoding/binary` package](https://pkg.go.dev/encoding/binary) — the standard library we use for serialization
- [Go `hash/crc32` package](https://pkg.go.dev/hash/crc32) — IEEE vs Castagnani polynomial implementations
