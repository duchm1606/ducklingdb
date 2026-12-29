# MVCC Foundations — HLC, Keys, and Metadata

How DucklingDB encodes time into the storage layer so that every write becomes a *version* rather than an *overwrite*, and multiple readers can see a consistent snapshot without locks.

---

## Why MVCC?

The LSM engine built in Phase B exposes a simple contract:

```
Put(key, value)    → key now maps to value
Get(key)           → returns the current value
Delete(key)        → key is gone
```

This is a single-version store. Every write destroys the previous value. That design fails as soon as you want to support:

- **Concurrent readers** that shouldn't block writers
- **Consistent snapshots** — a reader scanning 1000 keys shouldn't see some keys from before a concurrent write and some keys from after it
- **Historical reads** — "what was the value of `account:42` at 10:05 AM?"
- **Transactions** — a transaction commits a set of writes atomically; before commit, those writes must not be visible to anyone else

MVCC (Multi-Version Concurrency Control) solves this by keeping *every* version of *every* key, each tagged with a timestamp. Readers specify the timestamp they want to read at; they see a consistent snapshot as of that moment. Writers never overwrite — they append new versions.

The cost: more storage (later reclaimed by GC during compaction) and more bookkeeping. The benefit: lock-free reads, snapshot isolation, and a foundation for distributed transactions.

---

## MVCC by example

### The single-version problem

The LSM engine is a single-version store. Every write destroys the previous value:

```
Put("account:42", "balance=100")
Put("account:42", "balance=200")   ← destroys the old value
Get("account:42")                  → "balance=200" (the only answer possible)
```

This creates real problems. Consider a bank transfer: move $50 from account A to account B.

```
Writer:                          Reader (scanning all accounts):
  Put(A, balance=50)               ← writer subtracted $50 from A
                                   Get(A) → 50
                                   Get(B) → 100
                                   Total = 150  ← $50 vanished!
  Put(B, balance=150)              ← writer hasn't added $50 to B yet
```

The reader saw A *after* the debit but B *before* the credit. $50 disappeared. The only fix in a single-version world: lock the entire database during writes, so readers wait. That kills throughput.

### The multi-version solution

Instead of overwriting, every write creates a new version tagged with a timestamp:

```
Put(A, "100", timestamp=10)    → version (A, t=10) = "100"
Put(A, "200", timestamp=20)    → version (A, t=20) = "200"
Put(A, "300", timestamp=30)    → version (A, t=30) = "300"
```

Nothing was destroyed. The engine stores all three versions:

```
A @ t=30  →  "300"
A @ t=20  →  "200"
A @ t=10  →  "100"
```

### Reads — pick a timestamp, see a frozen snapshot

A reader says: "I want to read at timestamp 25." The engine finds the newest version with timestamp ≤ 25:

```
Get(A, timestamp=25):
  A @ t=30 → skip (30 > 25)
  A @ t=20 → hit!  (20 ≤ 25)
  return "200"

Get(A, timestamp=35):
  A @ t=30 → hit!  (30 ≤ 35)
  return "300"

Get(A, timestamp=5):
  A @ t=30 → skip
  A @ t=20 → skip
  A @ t=10 → skip (10 > 5)
  not found
```

Each reader sees a frozen snapshot of the database at their chosen timestamp. Writers don't interfere — they're appending new versions at newer timestamps.

### The bank transfer, solved

```
Writer (at t=30):                Reader (snapshot at t=25):
  Put(A, "50",  t=30)
  Put(B, "150", t=30)
                                   Get(A, t=25) → finds (A, t=20) = "100"
                                   Get(B, t=25) → finds (B, t=20) = "100"
                                   Total = 200  ← consistent!
```

The reader's snapshot is t=25. Both writes happened at t=30, invisible to the reader. A later reader at t=35 sees both writes — also consistent. No locks anywhere.

### Deletes — tombstone versions

A delete is not "remove the key." It's "write a version that says *deleted*":

```
Put(A, "100", t=10)
Put(A, "200", t=20)
Delete(A,     t=30)     → writes a tombstone version at t=30

Engine stores:
  A @ t=30  →  TOMBSTONE
  A @ t=20  →  "200"
  A @ t=10  →  "100"

Get(A, t=25) → finds (A, t=20) = "200"     ← before the delete
Get(A, t=35) → finds (A, t=30) = TOMBSTONE → "not found"
```

History is preserved. Readers before the delete still see the value.

### Write intents — uncommitted transaction writes

A transaction writes to multiple keys. Before it commits, those writes are **intents** — provisional versions that only the writing transaction can see.

```
Transaction T1 (id=abc, timestamp=20):
  Put(A, "200")   → writes intent version at (A, t=20)
                   → metadata: Txn=abc
  Put(B, "50")    → writes intent version at (B, t=20)
                   → metadata: Txn=abc
```

Another transaction T2 tries to read A:

```
T2: Get(A, t=25)
  → reads metadata for A
  → metadata.Txn = abc (not nil, not T2)
  → returns WriteIntentError   ← must wait for T1

T1: Get(A, t=25)
  → reads metadata for A
  → metadata.Txn = abc (that's us!)
  → reads the intent value → "200"   ← own writes visible
```

When T1 commits: intents are resolved — `Txn` is cleared, versions become visible to everyone.
When T1 aborts: intents are cleaned up — version entries and metadata are removed.

### The full lifecycle of a key

```
t=10: MVCCPut(A, "100", t=10)
      Engine:  meta(A) = {ts:10}           version(A,t=10) = "100"

t=20: MVCCPut(A, "200", t=20, txn=T1)     ← intent
      Engine:  meta(A) = {ts:20, txn:T1}   version(A,t=20) = "200"
                                            version(A,t=10) = "100"

t=20: T1 commits
      Engine:  meta(A) = {ts:20, txn:nil}  version(A,t=20) = "200"  ← now public

t=30: MVCCDelete(A, t=30)
      Engine:  meta(A) = {ts:30, del:true}  version(A,t=30) = TOMBSTONE
                                             version(A,t=20) = "200"
                                             version(A,t=10) = "100"
Readers:
  Get(A, t=15) → "100"       (sees t=10 version)
  Get(A, t=25) → "200"       (sees t=20 committed version)
  Get(A, t=35) → not found   (sees t=30 tombstone)
```

Old versions stay until GC during compaction reclaims them.

### Single-version vs MVCC

```
                    Single-version               MVCC
                    ─────────────               ────
Write               Overwrites previous          Appends new version
Read                Returns current value         Returns value at timestamp T
Delete              Removes the key               Writes tombstone version
Concurrent read     May see torn state            Sees consistent snapshot
Transaction write   Needs locks                   Write intent (visible only to owner)
History             Lost forever                  Preserved until GC
```

The LSM engine doesn't change. MVCC is a layer on top: it encodes timestamps into keys, stores metadata alongside versions, and resolves the right version at read time. The engine just sees sorted byte keys and values.

---

## Three pieces to build first

MVCC has three layered foundations before any read/write logic exists:

1. **HLC (Hybrid Logical Clock)** — produces the timestamps. Must be monotonic locally and causal across nodes.
2. **MVCC key encoding** — encodes `(raw_key, timestamp)` into a single byte sequence that sorts correctly in the LSM engine.
3. **MVCCMetadata** — per-key index entry tracking the newest version and any outstanding write intent.

This blog walks through all three.

---

## Part 1: Hybrid Logical Clock

### Two kinds of time

An HLC timestamp has two components:

```go
type Timestamp struct {
    WallTime int64  // physical time — nanoseconds since 1970
    Logical  int32  // logical time  — order counter
}
```

**Wall time** (physical time) is not calculated — it's read from the operating system's clock. `time.Now().UnixNano()` asks the OS, the OS asks the hardware crystal oscillator, and NTP keeps it roughly in sync with UTC. It answers: *"when did this happen in real time?"*

**Logical time** has nothing to do with what time it is. It's a counter that answers: *"in what order did things happen when the wall clock can't tell?"* It increments when two events land on the same nanosecond, and resets to 0 every time the wall clock advances.

Think of wall time as the **hour hand** on a clock. Logical time is the **"take a number" ticket** at a deli counter. When a new minute starts (wall time advances), the ticket counter resets. Within the same minute, the counter tells you who arrived first.

```
10:05:00  ticket #0   ← new minute, counter reset
10:05:00  ticket #1
10:05:00  ticket #2
10:06:00  ticket #0   ← new minute, counter reset again
```

| | Physical (WallTime) | Logical |
|---|---|---|
| Source | Hardware clock via OS | Incremented by software |
| Meaning | "When in real time?" | "In what order?" |
| Resets | Never (always moving forward, roughly) | Resets to 0 every time WallTime advances |
| Range | Nanoseconds since 1970 (~10^18) | Small counter, typically 0–10 |

The full timestamp `(WallTime, Logical)` gives a total ordering of every event, even when the clock isn't precise enough to tell them apart on its own. Comparison is lexicographic: first by `WallTime`, then by `Logical`. So `(5000, 2)` < `(5000, 3)` < `(5001, 0)`.

### The problem with wall clocks alone

A naive approach: use `time.Now()` for every write. Three problems:

**1. Two writes within the same nanosecond collide.** Modern CPUs issue billions of operations per second. `time.Now()` on most systems resolves to microseconds or hundreds of nanoseconds at best. Two concurrent writes can land on the same `WallTime`.

**2. Clock skew breaks causality across nodes.** Node A sends a message to Node B with timestamp `t_A`. Node B receives it, but Node B's wall clock is 50ms behind. When B generates a response timestamp `t_B`, we might have `t_B < t_A` — even though the response *happened after* the message. That violates causality and breaks any system built on it.

### The HLC rule

HLC attaches a logical counter to the wall time:

```go
type Timestamp struct {
    WallTime int64  // nanoseconds since Unix epoch
    Logical  int32  // tie-breaker
}
```

Comparison is lexicographic: first by `WallTime`, then by `Logical`. Two rules make it work:

**Now() rule:**
```
physical = wallClock.Now()
if physical > state.WallTime:
    state = (physical, 0)      // wall clock advanced, reset logical
else:
    state.Logical++            // wall didn't advance — bump logical
```

The `else` branch handles two cases together: multiple calls within the same nanosecond, *and* the wall clock going backward (NTP correction). In both cases the logical counter carries monotonicity so `Now()` is always strictly greater than the previous `Now()`.

**Update(remote) rule:**
```
state = max(local, remote, physical)
state.Logical++               // ensure strict advance
```

When a node receives a timestamp from another node, it absorbs it. After `Update(remote)`, any subsequent `Now()` on this node will return a timestamp greater than `remote`. This is the causality guarantee: if event A happened-before event B, then `timestamp(A) < timestamp(B)`.

### Trace

Two clocks, A and B. A's wall clock is at 1000, B's is 250ms behind at 750.

```
A.Now() = (1000, 0)            ← A generates t_A
[message travels to B]
B.Update(t_A = (1000, 0))      ← B absorbs the remote timestamp
  candidates: local=(750,0), remote=(1000,0), physical=(750,0)
  winner = (1000, 1)           ← strict advance past remote
B.Now() = (1000, 2)            ← every subsequent B timestamp > t_A
```

Even though B's wall clock is behind A's, the HLC update rule pulls B's state forward. Causality is preserved.

### Code walkthrough — Clock.Now

```go
func (c *Clock) Now() Timestamp {
    c.mu.Lock()
    defer c.mu.Unlock()

    physical := c.wall.Now()
    if physical > c.state.WallTime {
        c.state = Timestamp{WallTime: physical, Logical: 0}
    } else {
        c.state.Logical++
    }
    return c.state
}
```

The mutex is essential. Without it, two goroutines can both read `state`, both compute `state.Logical + 1`, and both return the same timestamp — a correctness bug.

### Code walkthrough — Clock.Update

```go
var next Timestamp
switch {
case physical >= c.state.WallTime && physical >= remote.WallTime:
    next = Timestamp{WallTime: physical, Logical: 0}
case c.state.WallTime >= remote.WallTime:
    next = Timestamp{WallTime: c.state.WallTime, Logical: c.state.Logical + 1}
default:
    next = Timestamp{WallTime: remote.WallTime, Logical: remote.Logical + 1}
}

if !c.state.Less(next) {
    next = c.state.Next()   // safety net
}
```

Three cases:
- **Physical wall wins** when it's ahead of both local state and remote. Reset logical.
- **Local state wins** when it's at least as current as remote. Bump logical.
- **Remote wins** otherwise. Increment past remote's logical.

The final guard handles a degenerate case where computed `next` is somehow ≤ `state` (shouldn't happen under the cases above, but cheap to enforce).

### Testing with ManualClock

```go
type ManualClock struct {
    mu    sync.Mutex
    nanos int64
}

func (m *ManualClock) Set(nanos int64)     { ... }
func (m *ManualClock) Increment(delta int64) { ... }
func (m *ManualClock) Now() int64          { return m.nanos }
```

`ManualClock` implements `WallClock` and lets tests drive time deterministically — stepping forward, jumping backward, pausing. Without it, HLC tests would be racy and flaky.

### Clock skew simulation (D.2)

With `ManualClock`, we can simulate real distributed scenarios on a single machine. Create two clocks with different starting times and exchange messages:

```
Node A: ManualClock at 1.000s
Node B: ManualClock at 0.750s  (250ms behind)

Round 1: A→B
  sentA     = A.Now()     → (1000000000, 0)
  receivedB = B.Update(sentA)  → (1000000000, 1)
  ← B jumped forward 250ms to match A, then incremented logical

Round 1: B→A
  sentB     = B.Now()     → (1000000000, 2)
  receivedA = A.Update(sentB)  → (1000000000, 3)
  ← A sees B's logical=2 (higher than A's 0), sets logical=3

Round 2: advance both by 1ms, repeat...
```

Every hop produces a strictly increasing timestamp. After 10 rounds of bidirectional messages, causality holds across every single hop — even though B's physical clock never catches up to A's.

**Three-node chain (A→B→C→A):** Node A at 0ms offset, B at +100ms, C at -150ms. A message circling through all three nodes returns to A with a timestamp strictly greater than A's initial. The 150ms backward skew on C doesn't break anything — HLC's Update rule pulls C forward when it receives B's timestamp.

**Backward jump:** After `ManualClock.Increment(-100ms)`, `Now()` still returns a timestamp ≥ the previous. WallTime holds; Logical increments.

**Forward jump:** After `ManualClock.Increment(+500ms)`, `Now()` jumps to the new wall time and Logical resets to 0.

### The Update bug we found and fixed

The original `Clock.Update` had a subtle bug when physical wall time equaled both local state and remote:

```
state=(1000, 0), remote=(1000, 2), physical=1000

Original code (first case: physical >= both):
  next = (1000, 0)        ← reset logical
  safety net: (1000,0) > state(1000,0)? NO → next = (1000, 1)
  Result: (1000, 1) ← BUT remote was (1000, 2)!
```

The safety net only guaranteed `next > state`, not `next > remote`. The fix: when two or more candidates share the maximum WallTime, pick the highest Logical among them and increment past it:

```go
default:
    maxWall := max(physical, state.WallTime, remote.WallTime)
    maxLogical := 0
    if state.WallTime == maxWall  { maxLogical = max(maxLogical, state.Logical) }
    if remote.WallTime == maxWall { maxLogical = max(maxLogical, remote.Logical) }
    next = (maxWall, maxLogical + 1)
```

Now: `state=(1000,0), remote=(1000,2)` → maxLogical=2 → next=(1000,3). Strictly greater than both.

---

## Part 2: MVCC key encoding

### The goal

A raw key like `user:42` has many versions over time. In the LSM engine, all of them must live together, sorted in a way that makes point reads efficient.

The desired layout on disk (for same raw key `user:42`):

```
user:42  metadata                   ← index entry, no timestamp
user:42  @ wall=1000, logical=0     ← newest
user:42  @ wall= 500, logical=3
user:42  @ wall= 500, logical=0
user:42  @ wall= 100, logical=0     ← oldest
user:43  metadata
user:43  @ wall= 200, logical=0
...
```

Three invariants to preserve:

1. **Metadata sorts before all versions of the same raw key.**
2. **Newer versions sort before older versions.**
3. **All versions of `user:42` sort before any version of `user:43`.**

### The encoding

```
<raw_key> 0x00 <wall_time_desc:8> <logical_desc:4>
          └─ 0x00 separator
```

`_desc` means the bytes are bit-complemented (XORed with 0xff). This flips the sort order: a larger timestamp produces a smaller byte sequence.

Example with wall=1000, logical=0 vs wall=500, logical=0:

```
wall=1000:  big-endian  = 00 00 00 00 00 00 03 E8
            complement  = FF FF FF FF FF FF FC 17
wall= 500:  big-endian  = 00 00 00 00 00 00 01 F4
            complement  = FF FF FF FF FF FF FE 0B
```

`FF...FC 17 < FF...FE 0B` — so the newer timestamp (1000) sorts first in byte order. That's exactly what we want for a forward scan.

### Why the 0x00 separator?

Two reasons:

**Distinguishing metadata from versioned keys.** Metadata is just `<raw_key> 0x00` — no timestamp suffix. Versioned keys are `<raw_key> 0x00 <12 bytes>`. The 0x00 terminator lets us tell them apart during decode.

**Ensuring metadata sorts first.** For the same raw key, `<raw_key> 0x00` is strictly shorter than `<raw_key> 0x00 <12 bytes>`. Byte comparison of the shorter prefix stops at the end of the shorter key, so metadata always sorts before versioned entries.

### Why timestamp suffixes don't leak across raw keys

Could the 12-byte timestamp suffix of `user:42` somehow collide with the start of `user:43`? No — because the 0x00 separator comes *before* the timestamp, and all comparisons for distinct raw keys are resolved by the raw keys themselves. By the time the compare reaches the 0x00 separator, the raw keys already match.

### Code walkthrough — Encode

```go
func Encode(k MVCCKey) []byte {
    if k.Timestamp.IsEmpty() {
        return EncodeMeta(k.Key)   // inline / metadata
    }

    out := make([]byte, len(k.Key)+1+tsSize)  // +1 sep, +12 timestamp
    copy(out, k.Key)
    out[len(k.Key)] = keySeparator            // 0x00
    encodeTimestampDesc(out[len(k.Key)+1:], k.Timestamp)
    return out
}

func encodeTimestampDesc(dst []byte, ts hlc.Timestamp) {
    binary.BigEndian.PutUint64(dst[0:8], uint64(ts.WallTime))
    for i := 0; i < 8; i++ { dst[i] = ^dst[i] }   // bitwise complement

    binary.BigEndian.PutUint32(dst[8:12], uint32(ts.Logical))
    for i := 8; i < 12; i++ { dst[i] = ^dst[i] }
}
```

Big-endian matters — it puts the most significant byte first, which is what byte-wise comparison needs to see. Little-endian would produce wrong orderings.

### Code walkthrough — Decode

```go
func Decode(encoded []byte) (MVCCKey, bool, error) {
    // Case 1: versioned key — 13th-to-last byte must be 0x00.
    if len(encoded) > tsSize {
        sepIdx := len(encoded) - tsSize - 1
        if encoded[sepIdx] == keySeparator {
            ts := decodeTimestampDesc(encoded[sepIdx+1:])
            rawKey := append([]byte{}, encoded[:sepIdx]...)
            return MVCCKey{Key: rawKey, Timestamp: ts}, true, nil
        }
    }
    // Case 2: metadata — last byte must be 0x00.
    if encoded[len(encoded)-1] == keySeparator {
        rawKey := append([]byte{}, encoded[:len(encoded)-1]...)
        return MVCCKey{Key: rawKey}, false, nil
    }
    return MVCCKey{}, false, fmt.Errorf("mvcc: malformed key")
}
```

Decode is length-driven, not separator-driven — the raw key itself may contain 0x00 bytes, so we can't split on the separator. Instead we trust the format: a 13-byte suffix means versioned, a 1-byte suffix means metadata.

### Point read pattern

To read `user:42` at timestamp T:

```
seek_key = Encode(MVCCKey{Key: "user:42", Timestamp: T})
iter.Seek(seek_key)
```

Because timestamps are descending, the first entry at or after `seek_key` is the newest version with timestamp ≤ T. That's exactly the MVCC read semantic: return the value that was visible at time T.

---

## Part 3: MVCCMetadata

### The role of metadata

Every raw key has one metadata entry plus zero or more version entries. Metadata lives at `EncodeMeta(rawKey)` — the unversioned slot that sorts first.

```go
type MVCCMetadata struct {
    Timestamp    hlc.Timestamp  // timestamp of the newest version
    Deleted      bool           // latest version is a tombstone
    Txn          *TxnID         // non-nil = outstanding write intent
    TxnTimestamp hlc.Timestamp  // intent's timestamp (may differ after push)
    KeyBytes     int64          // stats
    ValBytes     int64
}
```

Why have metadata at all? Why not just look at the newest version directly?

**1. Intent detection is O(1).** A write intent is an uncommitted transaction's write. Readers need to check whether the latest version is an intent before reading. With metadata, you read one byte slice and find out immediately. Without it, you'd have to scan for a special marker on every version read.

**2. Timestamp pushes.** A transaction can have its commit timestamp "pushed" forward by a conflicting reader. Metadata lets us update the intent's effective timestamp without rewriting the versioned entry until commit.

**3. Size accounting.** Stats for compaction throttling and range-size tracking need an aggregate view that's cheap to compute.

### Storing metadata

Metadata is stored in the same LSM engine as versioned data, at the metadata key slot:

```
engine.Put(EncodeMeta("user:42"), metadata.Encode())
```

Because `EncodeMeta` produces `user:42<0x00>` and versioned keys produce `user:42<0x00><12 bytes>`, they coexist naturally in the same sorted keyspace. A scan of all keys with prefix `user:42<0x00>` yields metadata first, then all versions newest-first.

### TxnID

We use `[16]byte` instead of importing `github.com/google/uuid`:

```go
type TxnID [16]byte

func (t TxnID) IsZero() bool { ... }
```

Rationale: avoid external dependencies for a value that's really just 16 bytes of uniqueness. Any transaction identifier can be marshaled into this type.

### Encoding choice — JSON

```go
func (m *MVCCMetadata) Encode() ([]byte, error) {
    return json.Marshal(m)
}
```

JSON was chosen for the same reason the SSTable metadata store uses it: metadata is read infrequently and JSON is easy to inspect with a text editor. A binary format would be marginally faster and smaller but adds complexity without measurable benefit at M1's workload.

---

## Part 4: MVCCGet — the read path

### The problem

Given a raw key and a timestamp T, return the newest version with timestamp ≤ T. But also: detect uncommitted intents from other transactions and block if necessary.

Why not just seek directly to the version? Because an intent at a *newer* timestamp than yours can still block your read. If you seek to `(A, t=25)` and find `(A, t=20) = "200"`, you'd return it happily — but you missed that `(A, t=30)` is an uncommitted intent from another transaction. That's a dirty read.

### The algorithm

```
Step 1: Read metadata at EncodeMeta(key)
        → absent? key was never written → not found

Step 2: Check for intents in metadata
        → intent from another txn at timestamp ≤ T? → WriteIntentError
        → intent from our own txn? → allow
        → intent at timestamp > T? → skip (it's in the future)

Step 3: Seek to Encode(key, T) using an iterator
        → first hit is the newest version ≤ T (thanks to descending encoding)
        → verify it's still the same raw key (seek might overshoot)
        → if tombstone → not found
        → otherwise → return value
```

### MVCC value encoding

The LSM engine doesn't know about MVCC. It stores raw bytes. We need to distinguish "this value is live data" from "this value is a deletion tombstone" inside the value bytes themselves. A 1-byte tag prefix:

```go
const (
    mvccValueTagLive      byte = 0x01   // [0x01][user data...]
    mvccValueTagTombstone byte = 0x00   // [0x00]
)
```

`encodeMVCCValue([]byte("hello"))` → `[0x01, 'h', 'e', 'l', 'l', 'o']`
`encodeMVCCTombstone()` → `[0x00]`
`decodeMVCCValue(raw)` → strips the tag, returns `(value, isTombstone)`

Why not use the LSM engine's own tombstone mechanism (`IsTombstone`)? Because LSM tombstones mean "this key is deleted from the engine." MVCC tombstones mean "this *version* of this key records a user-level delete at this timestamp." They're different concepts at different layers.

### Code walkthrough

```go
func MVCCGet(engine storage.Engine, key []byte, timestamp hlc.Timestamp, opts ReadOptions) ([]byte, error) {
    // Step 1: Read metadata.
    metaKey := EncodeMeta(key)
    metaVal, err := engine.Get(metaKey)
    if errors.Is(err, storage.ErrKeyNotFound) {
        return nil, storage.ErrKeyNotFound   // key never written
    }
    meta, _ := DecodeMetadata(metaVal)
```

One `engine.Get` call. If the metadata key doesn't exist, the raw key has never been written by any MVCC operation — early return.

```go
    // Step 2: Intent check.
    if meta.HasIntent() {
        intentVisible := meta.TxnTimestamp.LessEq(timestamp)
        ownIntent := opts.Txn != nil && *opts.Txn == *meta.Txn

        if intentVisible && !ownIntent {
            return nil, ErrWriteIntent
        }
    }
```

Two booleans make the logic explicit:

| intentVisible | ownIntent | Result |
|---|---|---|
| false | false | Skip (intent is in the future) |
| false | true | Skip (future, doesn't matter) |
| true | true | Allow (reading our own write) |
| true | false | **Block** (another txn's uncommitted write) |

```go
    // Step 3: Seek to the version.
    iter, _ := engine.NewIterator()
    defer iter.Close()

    seekKey := Encode(MVCCKey{Key: key, Timestamp: timestamp})
    if !iter.Seek(seekKey) {
        return nil, storage.ErrKeyNotFound
    }
```

`Seek(Encode(A, t=25))` lands on the first LSM entry at or after our seek key. Because timestamps are descending, "at or after" in byte order means "at or before" in timestamp order — so the first hit is the newest version with timestamp ≤ 25.

```go
    // Verify we're still on the same raw key.
    found, versioned, _ := Decode(iter.Key())
    if !versioned || !bytesEqual(found.Key, key) {
        return nil, storage.ErrKeyNotFound
    }

    // Check the MVCC value tag.
    value, isTombstone := decodeMVCCValue(iter.Value())
    if isTombstone {
        return nil, storage.ErrKeyNotFound
    }

    return copyBytes(value), nil
```

`copyBytes` is essential — the iterator's `Value()` returns a reference to internal memory. If the caller holds the returned slice after the iterator closes, the data is garbage. Defensive copy.

### Traced scenarios

**Normal read:**
```
Engine: meta(A)={ts:20}  (A,t=20)="v2"  (A,t=10)="v1"
MVCCGet(A, t=25): meta ok, no intent, Seek(A,t=25) → lands on (A,t=20) → "v2"
```

**Tombstone:**
```
Engine: meta(A)={ts:30,del}  (A,t=30)=TOMBSTONE  (A,t=10)="v1"
MVCCGet(A, t=35): Seek → lands on (A,t=30) → tag=0x00 → not found
MVCCGet(A, t=15): Seek → lands on (A,t=10) → tag=0x01 → "v1"
```

**Foreign intent blocks:**
```
Engine: meta(A)={ts:20,txn:T1}  (A,t=20)="intent"  (A,t=10)="v1"
MVCCGet(A, t=25, txn=T2): meta.Txn=T1≠T2, intentVisible=true → WriteIntentError
```

**Own intent allowed:**
```
MVCCGet(A, t=25, txn=T1): meta.Txn=T1==T1 → skip check → Seek → "intent"
```

**Future intent skipped:**
```
Engine: meta(A)={ts:30,txn:T1,txn_ts:30}  (A,t=30)="future"  (A,t=10)="committed"
MVCCGet(A, t=20): intentVisible=(30≤20)=false → skip → Seek(A,t=20) → (A,t=10) → "committed"
```

---

## Part 5: MVCCPut — the write path

### The algorithm

MVCCPut mirrors MVCCGet's first step — read metadata to check for conflicts — then writes two things:

```
Step 1: Read metadata (may not exist — first write to this key)

Step 2: If metadata has an intent from a DIFFERENT transaction → WriteIntentError
        (Two transactions can't both have intents on the same key)

Step 3: Write the versioned entry
        engine.Put(Encode(key, T), encodeMVCCValue(value))

Step 4: Update metadata
        - Set Timestamp to T
        - If transactional: set Txn and TxnTimestamp
        - If non-transactional: clear Txn
        engine.Put(EncodeMeta(key), metadata.Encode())
```

### Why check metadata before writing?

Same reason as MVCCGet — **intents are exclusive locks**. If transaction T1 has an intent on key A, transaction T2 cannot write to A until T1 commits or aborts. Without this check, two transactions could both write intents to the same key, and on commit we wouldn't know which value wins.

But there's one exception: a transaction can overwrite its own intent. This happens when a transaction writes to the same key twice — the second write replaces the first intent.

### Code walkthrough

```go
func MVCCPut(engine storage.Engine, key []byte, timestamp hlc.Timestamp, value []byte, txn *TxnID) error {
    // Step 1: Read existing metadata (may not exist).
    var meta MVCCMetadata
    if metaVal, err := engine.Get(metaKey); err == nil {
        meta, _ = DecodeMetadata(metaVal)
    }

    // Step 2: Check for conflicting intents.
    if meta.HasIntent() {
        ownIntent := txn != nil && *txn == *meta.Txn
        if !ownIntent {
            return ErrWriteIntent
        }
    }

    // Step 3: Write the versioned entry.
    engine.Put(Encode(MVCCKey{Key: key, Timestamp: timestamp}), encodeMVCCValue(value))

    // Step 4: Update metadata.
    meta.Timestamp = timestamp
    meta.Deleted = false
    if txn != nil {
        meta.Txn = txn
        meta.TxnTimestamp = timestamp
    } else {
        meta.Txn = nil   // non-transactional: immediately committed
    }
    engine.Put(metaKey, meta.Encode())
}
```

The `txn *TxnID` parameter controls the behavior:
- `txn = nil` → **non-transactional write**. The version is immediately committed — visible to all readers. Metadata has no `Txn` field.
- `txn = &T1` → **transactional write (intent)**. The version is only visible to T1 until it commits. Metadata stores `Txn=T1` so other transactions know to block.

### Traced scenarios

**First write to a new key (non-transactional):**
```
Metadata: absent
MVCCPut(A, t=10, "100", txn=nil):
  meta not found → ok
  engine.Put(Encode(A,t=10), [0x01,"100"])
  engine.Put(EncodeMeta(A), {ts:10, del:false})
```

**Conflicting intent → blocked:**
```
Metadata: {ts:20, txn:T1}
MVCCPut(A, t=25, "300", txn=T2):
  meta.Txn=T1, T1≠T2 → WriteIntentError
```

**Overwriting own intent → allowed:**
```
Metadata: {ts:20, txn:T1}
MVCCPut(A, t=20, "updated", txn=T1):
  meta.Txn=T1, T1==T1 → allowed
  overwrites version at (A,t=20), updates metadata
```

---

## Part 6: MVCCDelete and MVCCScan

### MVCCDelete — a tombstone put

MVCCDelete is almost identical to MVCCPut. The only difference: instead of writing `encodeMVCCValue(value)`, it writes `encodeMVCCTombstone()` — a single `0x00` byte. The metadata is updated with `Deleted: true`.

```go
func MVCCDelete(engine, key, timestamp, txn) error {
    // Same steps 1-2 as MVCCPut: read meta, check intent conflicts

    // Step 3: Write a tombstone version instead of a live value
    engine.Put(Encode(key, timestamp), encodeMVCCTombstone())

    // Step 4: Update metadata with Deleted=true
    meta.Deleted = true
    engine.Put(EncodeMeta(key), meta.Encode())
}
```

The intent conflict logic is exactly the same — if T1 has an intent on key A, T2 cannot delete A until T1 resolves.

### MVCCScan — range reads

`MVCCScan(engine, start, end, timestamp)` returns all key-value pairs in `[start, end)` as of timestamp T.

The naive approach would be to call MVCCGet for every possible key — but we don't know which keys exist. Instead, we use **metadata entries as an index**:

```
Step 1: Seek iterator to EncodeMeta(start)

Step 2: For each entry:
        - Skip versioned entries (we only care about metadata)
        - Decode the metadata entry to get the raw key
        - If raw key ≥ end → stop
        - Call MVCCGet for this raw key at timestamp T
        - If value found → add to results
        - Skip forward to next raw key's metadata

Step 3: Return results
```

The key insight: we **hop from metadata to metadata**. We never iterate through individual versions — MVCCGet handles version resolution internally.

### Skipping to the next raw key

After resolving one raw key, we need to jump past all its versions to find the next key's metadata. We use `nextKeyPrefix`:

```go
func nextKeyPrefix(key []byte) []byte {
    next := make([]byte, len(key)+1)
    copy(next, key)
    next[len(key)] = 0x00
    return next
}
```

For raw key `"abc"`, `nextKeyPrefix` returns `"abc\x00"`. In the MVCC encoding, `EncodeMeta("abc\x00")` = `abc 0x00 0x00` which sorts after all versions of `"abc"` (which look like `abc 0x00 <12 timestamp bytes>`). So `iter.Seek(EncodeMeta("abc\x00"))` lands on the next raw key's metadata.

### Code walkthrough

```go
func MVCCScan(engine, start, end, timestamp, opts) ([]KeyValue, error) {
    iter, _ := engine.NewIterator()
    defer iter.Close()

    var results []KeyValue
    iter.Seek(EncodeMeta(start))

    for iter.Valid() {
        mk, versioned, _ := Decode(iter.Key())

        if versioned { iter.Next(); continue }  // skip version entries

        rawKey := mk.Key
        if end != nil && rawKey >= end { break }  // past range

        // Resolve this key using MVCCGet (handles intents, tombstones)
        value, err := MVCCGet(engine, rawKey, timestamp, opts)
        if err == nil {
            results = append(results, KeyValue{Key: rawKey, Value: value})
        } else if !errors.Is(err, storage.ErrKeyNotFound) {
            return nil, err  // propagate WriteIntentError etc.
        }

        // Jump to next raw key's metadata
        iter.Seek(EncodeMeta(nextKeyPrefix(rawKey)))
    }
    return results, nil
}
```

Why call MVCCGet instead of resolving the version inline? MVCCGet already handles all the edge cases (intent detection, tombstone checking, version selection). Reusing it keeps the scan code simple and ensures consistent behavior between point reads and range reads.

### Traced scenario

```
Engine has keys: a@t10, b@t10, c@t10, d@t10, e@t10
Delete b at t=20

MVCCScan(start="b", end="d", timestamp=25):
  Seek(EncodeMeta("b"))
  → metadata for "b"
  → rawKey="b", "b" < "d" → in range
  → MVCCGet("b", t=25) → tombstone at t=20 → not found → skip
  → Seek(EncodeMeta("b\x00")) → lands on metadata for "c"
  → rawKey="c", "c" < "d" → in range
  → MVCCGet("c", t=25) → "vc" → add to results
  → Seek(EncodeMeta("c\x00")) → lands on metadata for "d"
  → rawKey="d", "d" >= "d" → stop
  Return: [{c, "vc"}]
```

---

## Part 7: Intent Resolution — committing and aborting

### The problem

When a transaction finishes, its intents are left in the engine as provisional writes. They must be **resolved** — either promoted to permanent committed versions, or cleaned up as if they never happened.

### Commit resolution

**Same timestamp** (the simple case): T1 wrote an intent at `(A, t=20)` and commits at t=20.

```
Before:  meta(A) = {ts:20, txn:T1}     (A,t=20) = "200"
After:   meta(A) = {ts:20, txn:nil}    (A,t=20) = "200"  ← unchanged, now public
```

Just clear `Txn` from metadata. The version stays where it is.

**Pushed timestamp**: T1 wrote at t=20 but a conflicting reader pushed the commit timestamp to t=30.

```
Before:  meta(A) = {ts:20, txn:T1}     (A,t=20) = "200"
After:   meta(A) = {ts:30, txn:nil}    (A,t=30) = "200"  ← moved
                                         (A,t=20) = deleted
```

The version must be **rewritten** at the new timestamp. Otherwise a reader at t=22 would incorrectly see the value (it was committed at t=30, not t=20). The old slot is deleted via `engine.Delete`.

### Abort resolution

T1 aborts. Its intent must disappear as if it never happened.

```
Before:  meta(A) = {ts:20, txn:T1}     (A,t=20) = "intent"    (A,t=10) = "committed"
After:   meta(A) = {ts:10}             (A,t=20) = deleted      (A,t=10) = "committed"
```

Two things happen:
1. Delete the intent's versioned entry
2. Revert metadata to the previous committed version's state

If there was no previous version, metadata is deleted entirely — the key goes back to "never written."

### The ordering bug and fix

The initial implementation deleted the intent entry first, then called `findPreviousVersion`. But `engine.Delete` writes an LSM-level tombstone, and the iterator's `DeletedFilterIterator` skips tombstones. So `Seek(intentKey)` would skip past the (now-deleted) intent and land directly on the previous version — then `Next()` would overshoot past it.

Fix: find the previous version **before** deleting the intent. The iterator sees the intent entry, `Next()` advances to the previous version correctly, then we delete the intent after.

```go
func resolveAbort(engine, key, metaKey, intentTimestamp) error {
    // 1. Find previous version FIRST (intent still exists in engine)
    prev, exists, isTombstone, _ := findPreviousVersion(engine, key, intentTimestamp)

    // 2. NOW delete the intent
    engine.Delete(Encode(key, intentTimestamp))

    // 3. Revert or remove metadata
    if !exists {
        engine.Delete(metaKey)   // no prior version → key never existed
    } else {
        meta = {Timestamp: prev, Deleted: isTombstone}
        engine.Put(metaKey, meta.Encode())
    }
}
```

### findPreviousVersion — scanning backwards

```go
func findPreviousVersion(engine, key, afterTimestamp) (Timestamp, bool, bool, error) {
    iter, _ := engine.NewIterator()
    iter.Seek(Encode(key, afterTimestamp))   // lands on the intent
    iter.Next()                               // advance to the next older version

    found, versioned, _ := Decode(iter.Key())
    if !versioned || found.Key != key {
        return ..., false, ...   // no previous version for this key
    }

    _, isTombstone := decodeMVCCValue(iter.Value())
    return found.Timestamp, true, isTombstone, nil
}
```

Because timestamps are descending, `Next()` after the intent's position yields the next older version of the same key. If the key changes, there was no prior version.

### Traced scenarios

**Commit at same timestamp:**
```
MVCCResolveWriteIntent(A, T1, Committed, t=20):
  meta.Txn=T1 ✓ → clear Txn → meta(A)={ts:20}
  (A,t=20) untouched, now visible to all
```

**Commit with pushed timestamp (20→30):**
```
MVCCResolveWriteIntent(A, T1, Committed, t=30):
  read old value from (A,t=20) → "200"
  write (A,t=30) = "200"
  delete (A,t=20)
  meta(A)={ts:30, txn:nil}
  
  Get(A, t=25) → not found (committed at 30)
  Get(A, t=35) → "200"
```

**Abort with previous version:**
```
MVCCResolveWriteIntent(A, T1, Aborted, _):
  findPreviousVersion → (A,t=10) exists, not tombstone
  delete (A,t=20)
  meta(A)={ts:10}
  
  Get(A, t=25) → "committed" (the old value at t=10)
```

**Abort, previous was tombstone:**
```
MVCCResolveWriteIntent(A, T1, Aborted, _):
  findPreviousVersion → (A,t=20) is tombstone
  delete (A,t=30)
  meta(A)={ts:20, del:true}
  
  Get(A, t=35) → not found (reverted to deleted state)
```

**Wrong txn → no-op:**
```
meta.Txn=T1, resolve called with T2 → T1≠T2 → return nil (do nothing)
Intent is still there, T2 didn't own it.
```

---

## Part 8: Inline Values and MVCC Garbage Collection

### Inline values — data that doesn't need history

Some data doesn't need versioning: transaction records, range descriptors, cluster metadata. These are internal bookkeeping entries updated in-place. Storing them with timestamps and multiple versions would waste space.

The solution: when `timestamp=0`, the value is stored directly inside the metadata entry — no versioned entry is created.

```go
// MVCCPut, inline path (timestamp is zero):
if timestamp.IsEmpty() {
    meta.InlineValue = append([]byte{}, value...)
    engine.Put(metaKey, meta.Encode())
    return  // no versioned entry written
}
```

```go
// MVCCGet, inline path:
if timestamp.IsEmpty() {
    if meta.IsInline() {
        return meta.InlineValue
    }
    return ErrKeyNotFound
}
```

Inline values live entirely inside `MVCCMetadata.InlineValue`. One key, one value, no history, no timestamps. Reading at `timestamp=0` checks the metadata directly; reading at any non-zero timestamp doesn't find them.

```
MVCCPut("txn:T1", t=0, "status=pending")
  → meta("txn:T1") = {InlineValue: "status=pending"}
  → no versioned entry at (txn:T1, t=anything)

MVCCGet("txn:T1", t=0) → "status=pending"
MVCCGet("txn:T1", t=100) → not found  (inline values are invisible at non-zero timestamps)
```

### MVCC Garbage Collection — reclaiming dead versions

Over time, old versions pile up. If key A was written 100 times, there are 100 versions on disk. Readers only need versions back to the oldest active transaction's timestamp. Everything older is dead weight.

`MVCCGarbageCollect(engine, gcThreshold)` scans the keyspace and applies four rules:

```
Rule 1: Keep all versions with timestamp > gcThreshold
Rule 2: Always keep the newest version (it's the current state)
Rule 3: Drop all other versions ≤ gcThreshold
Rule 4: If newest version is a tombstone AND ≤ gcThreshold → drop everything
         (the key is fully dead, remove all traces including metadata)
```

### Why rule 2 matters

```
Key A: versions at t=5, t=10  (both ≤ threshold of t=100)
```

Without rule 2, GC would drop both versions. But `t=10` is the current state of key A — dropping it means the key vanishes even though it was never deleted. Rule 2 protects the newest version regardless of age.

### Why rule 4 matters

```
Key A: t=10 = "value", t=20 = TOMBSTONE  (both ≤ threshold of t=100)
```

The key was deleted at t=20. The tombstone's job was to shadow the value at t=10 for readers between t=20 and now. If the GC threshold is past t=20, no active reader will ever need either entry. Drop both and delete the metadata — the key is fully erased.

### Code walkthrough — gcKey

```go
func gcKey(engine, key, gcThreshold) error {
    versions := collectVersions(engine, key)  // newest first
    newest := versions[0]

    // Rule 4: dead tombstone → full cleanup
    if newest.isTombstone && newest.timestamp.LessEq(gcThreshold) {
        for _, v := range versions {
            engine.Delete(Encode(key, v.timestamp))
        }
        engine.Delete(EncodeMeta(key))
        return nil
    }

    // Rules 1-3: skip index 0 (newest, always keep), drop old rest
    for i := 1; i < len(versions); i++ {
        if versions[i].timestamp.LessEq(gcThreshold) {
            engine.Delete(Encode(key, versions[i].timestamp))
        }
    }
    return nil
}
```

The loop starts at index 1, skipping the newest. Combined with the `LessEq` check, this implements all three rules in four lines.

### Traced scenario

```
Key A: versions at t=10("v1"), t=20("v2"), t=30("v3"), t=40("v4"), t=50("v5")
GC threshold = t=30

collectVersions → [{t=50}, {t=40}, {t=30}, {t=20}, {t=10}]
newest = {t=50}, not tombstone → skip rule 4

i=1: t=40 ≤ 30? no  → keep
i=2: t=30 ≤ 30? yes → delete
i=3: t=20 ≤ 30? yes → delete
i=4: t=10 ≤ 30? yes → delete

After: versions t=50 and t=40 remain. Get(A, t=40)→"v4", Get(A, t=50)→"v5".
       Get(A, t=30)→ not found (version deleted).
```

---

## Phase C complete

With inline values and GC, all seven Phase C components are done:

| Step | What it does |
|---|---|
| D.1 HLC | Monotonic, causality-preserving timestamps |
| C.1 Key encoding | `(raw_key, timestamp)` → sorted byte sequence, descending timestamps |
| C.2 Metadata | Per-key index: newest version, intent pointer, inline values |
| C.3 MVCCGet | Point read at timestamp T with intent detection |
| C.4 MVCCPut | Write versioned entry or intent with conflict check |
| C.5 Scan/Delete | Range scan via metadata hopping; delete as tombstone put |
| C.6 Intent resolution | Commit (with timestamp push) or abort |
| C.7 Inline + GC | Unversioned values; drop old versions below threshold |

The MVCC layer sits entirely on top of the LSM engine. The engine doesn't know about timestamps, versions, or transactions — it just stores sorted byte keys and values. MVCC encodes its semantics into the key and value bytes, using the engine as a durable sorted map.
