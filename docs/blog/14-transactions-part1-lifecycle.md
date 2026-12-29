# Transactions, Part 1 — The Transaction Record and Lifecycle

How DucklingDB turns MVCC's timestamped reads and writes into a real transaction system. This post covers Steps 1 and 2 of the M2 roadmap: the transaction record and the coordinator that drives Begin → Get/Put → Commit/Abort.

---

## Why we need a transaction layer

Phase C gave us MVCC: every write is a timestamped version, every read sees a snapshot at some timestamp, and intents (writes tagged with a TxnID) can be committed or aborted via `MVCCResolveWriteIntent`. That sounds like we already have transactions. Almost — but one piece is missing:

**Who decides whether an intent becomes a committed value or disappears?**

When transaction A writes an intent at key X, and transaction B later reads X, B needs to know: is A still alive and I have a real conflict, or has A already committed and I just need to finalize A's intent, or has A been aborted and I should ignore the intent?

MVCC alone can't answer that. We need a **transaction record** — a durable per-transaction object that says "I am PENDING / COMMITTED / ABORTED." That record is the single source of truth. Once we have it, an intent plus the record together tell you exactly what the intent means:


| Intent's TxnID resolves to... | What the intent really is                                  |
| ----------------------------- | ---------------------------------------------------------- |
| A PENDING record              | A real in-flight write — resolve the conflict              |
| A COMMITTED record            | A committed value that just hasn't been finalized yet      |
| An ABORTED record             | Garbage from a dead transaction — clean it up              |
| No record at all              | Effectively aborted (record was never written or was GC'd) |


This post builds the record and the coordinator that manages it.

---

## The transaction record

A transaction in DucklingDB looks like this:

```go
type Transaction struct {
    ID             mvcc.TxnID     // 16-byte unique identifier
    Status         TxnStatus      // PENDING, COMMITTED, or ABORTED
    Isolation      IsolationLevel // SSI (default) or SI
    ReadTimestamp  hlc.Timestamp  // snapshot point for reads
    WriteTimestamp hlc.Timestamp  // candidate commit timestamp
    MaxTimestamp   hlc.Timestamp  // ReadTimestamp + clock maxOffset
    Priority       int32          // random; higher wins conflicts
    IntentKeys     [][]byte       // keys with outstanding intents
    LastHeartbeat  hlc.Timestamp  // liveness indicator
}
```

Each field has a precise purpose. The ones worth dwelling on:

**ReadTimestamp vs. WriteTimestamp.** A transaction reads at one timestamp and writes at another. Initially they're equal — set by `clock.Now()` at Begin. But conflicts can push WriteTimestamp forward without touching ReadTimestamp. This divergence is the heart of how CockroachDB handles concurrency: reads always see a consistent snapshot (ReadTimestamp), but the commit point can slide forward in time to avoid blocking.

The isolation level decides whether a pushed WriteTimestamp is acceptable:

- **SSI** (default): if `WriteTimestamp > ReadTimestamp` at commit time, the transaction must restart. The snapshot and the commit point must agree.
- **SI**: any value is fine. This allows write skew but avoids restarts.

We'll wire those rules up in Steps 6 and 7. For now the coordinator sets both timestamps equal and we're done.

**MaxTimestamp.** CockroachDB runs on distributed clocks with a bounded skew (`maxOffset`). A value written by another node with a timestamp in `(ReadTimestamp, ReadTimestamp + maxOffset]` might have actually happened *before* this transaction began — we just can't tell. When a read hits such a value, the transaction restarts past it. This is the uncertainty window. We record MaxTimestamp in the record so future conflict code has everything it needs. On a single node the field is dormant; it becomes active in Step 9.

**Priority.** When two transactions conflict, the tie-breaker is priority. Higher priority wins: the loser is aborted. Priority is a random int32 assigned at Begin. Restarts bump priority, so the same transaction gets less likely to lose the same fight twice. This is how CockroachDB avoids deterministic livelock between two equal-priority conflicting transactions.

**IntentKeys.** Every Put or Delete writes an intent. Commit and Abort need to know where those intents are so they can resolve each one. We keep the list on the record itself — that way, even if the coordinator crashes between writing an intent and committing, a recovery process can load the record and finish the job.

### Storage: inline MVCC value

The record is stored as an **inline MVCC value** (`timestamp = 0`) at a well-known engine key:

```
TxnRecordKey(id) = [0x00, 't', 'x', 'n', '-', <16 bytes of id>]
```

Two design choices here:

**Why inline?** Because the record is a mutable pointer to current state, not a versioned history. Each Commit/Abort overwrites PENDING → terminal status. MVCC's inline support (from Step C.7) is exactly this: one value, updated in place, no per-timestamp version entries. Committing a transaction is just an `MVCCPut` at timestamp 0 with the new status.

**Why the leading `\x00` byte?** It reserves a system namespace. User keys, by convention, never start with 0x00 — so transaction records live in a region that can't collide with application data. Future system-level data (range descriptors, meta1/meta2, etc.) will use the same trick with different prefixes.

```go
var txnRecordPrefix = []byte{0x00, 't', 'x', 'n', '-'}

func TxnRecordKey(id mvcc.TxnID) []byte {
    out := make([]byte, 0, len(txnRecordPrefix)+len(id))
    out = append(out, txnRecordPrefix...)
    out = append(out, id[:]...)
    return out
}
```

Deterministic: same TxnID → same key. Any coordinator, reader, or recovery process that knows a TxnID can find the record.

---

## The coordinator

A `TxnCoordSender` is what callers actually hold. It wraps a `Transaction` record and an engine, and exposes the familiar shape:

```go
tc, err := txn.Begin(engine, clock, txn.SSI)
value, err := tc.Get([]byte("account:42"))
err = tc.Put([]byte("account:42"), []byte("balance=200"))
err = tc.Commit()   // or tc.Abort()
```

The coordinator is thin — it translates user-level calls into MVCC calls while keeping the record in sync.

### Begin

```go
func Begin(engine storage.Engine, clock *hlc.Clock, iso IsolationLevel) (*TxnCoordSender, error) {
    id, _ := newTxnID()               // crypto/rand → 16 bytes
    priority, _ := randomPriority()   // crypto/rand → non-negative int32
    ts := clock.Now()                 // HLC timestamp

    tc := &TxnCoordSender{
        engine: engine,
        clock:  clock,
        txn: Transaction{
            ID:             id,
            Status:         TxnPending,
            Isolation:      iso,
            ReadTimestamp:  ts,
            WriteTimestamp: ts,
            MaxTimestamp:   ts + maxOffset,
            Priority:       priority,
            LastHeartbeat:  ts,
        },
    }
    return tc, tc.writeTxnRecord()
}
```

Four things happen:

1. Allocate a fresh TxnID. We use `crypto/rand` for 16 bytes — UUID-like uniqueness without an external dependency.
2. Get a timestamp from HLC. Both read and write timestamps start here.
3. Assign a random priority.
4. **Durably write the PENDING record.** This is the transaction's birth certificate. From this moment on, any other transaction that encounters our intents can look us up and find out we're alive.

### Get

```go
func (tc *TxnCoordSender) Get(key []byte) ([]byte, error) {
    return mvcc.MVCCGet(tc.engine, key, tc.txn.ReadTimestamp, mvcc.ReadOptions{
        Txn: &tc.txn.ID,
    })
}
```

Reads happen at the transaction's `ReadTimestamp` and pass the TxnID so MVCC knows we own any intents we encounter (our own writes are visible to us). That's it — MVCC already does all the snapshot work.

### Put

```go
func (tc *TxnCoordSender) Put(key, value []byte) error {
    if err := mvcc.MVCCPut(tc.engine, key, tc.txn.WriteTimestamp, value, &tc.txn.ID); err != nil {
        return err   // could be ErrWriteIntent — Step 4 handles it
    }
    tc.txn.AddIntentKey(key)
    return tc.writeTxnRecord()   // persist the updated IntentKeys
}
```

Two subtleties:

**Why persist the record after every write?** Because the record is the recovery anchor. Imagine: we write an intent at key X, then crash before updating the record. The intent is in the engine, but no record lists it as one of our intents. Commit/Abort wouldn't resolve it — it's orphaned. So we flush the record after each write. A real system would batch this; for educational clarity, we flush every time.

**What about `ErrWriteIntent`?** If another transaction already has an intent at this key, MVCC refuses the write and returns `ErrWriteIntent`. For now we propagate the error up. Step 4 will catch it and decide whether to abort the blocker, restart ourselves, or wait — the priority fight.

### Commit and Abort

This is where the ordering matters most:

```go
func (tc *TxnCoordSender) Commit() error {
    tc.txn.Status = TxnCommitted
    if err := tc.writeTxnRecord(); err != nil {
        return err                  // not committed yet
    }
    return tc.resolveIntents(mvcc.TxnCommitted, tc.txn.WriteTimestamp)
}
```

**Rule: the record is the atomic commit point. Intent resolution is cleanup.**

If we resolved intents first and then updated the record, a crash in the middle would leave some intents resolved as committed, some still PENDING, and the record still saying PENDING — an inconsistent mess.

By flipping the record first, we commit to a decision: the transaction either committed or didn't, determined by a single write. If we crash during the intent-resolution loop that follows, any reader that later hits an unresolved intent will look up our record, see COMMITTED, and finalize the intent on the spot. No data is lost or silently abandoned.

Abort works the same way: mark the record ABORTED, then iterate intents calling `MVCCResolveWriteIntent(..., TxnAborted, ...)`, which deletes each intent and reverts metadata to the previous committed version.

---

## Walkthrough: a committed transaction

Let's trace a full transaction end to end.

```go
tc, _ := txn.Begin(engine, clock, txn.SSI)
//   engine now contains:
//     TxnRecordKey(tc.ID) = {status: PENDING, readTS: 1000.0, writeTS: 1000.0, intents: []}

tc.Put([]byte("a"), []byte("1"))
//   engine now contains:
//     TxnRecordKey(tc.ID) = {status: PENDING, ..., intents: ["a"]}
//     MVCC metadata @ a   = {timestamp: 1000.0, txn: tc.ID, txnTS: 1000.0}
//     MVCC version @ a@1000.0 = "1"  (tagged as live, tag=0x01)

tc.Put([]byte("b"), []byte("2"))
//   TxnRecordKey(tc.ID) = {status: PENDING, ..., intents: ["a", "b"]}
//   MVCC metadata @ b   = {timestamp: 1000.0, txn: tc.ID, txnTS: 1000.0}
//   MVCC version @ b@1000.0 = "2"

tc.Commit()
//   Step 1 (record flip):
//     TxnRecordKey(tc.ID) = {status: COMMITTED, ...}   ← atomic commit point
//
//   Step 2 (resolve intent "a"):
//     MVCC metadata @ a = {timestamp: 1000.0, txn: nil}   ← intent cleared
//
//   Step 3 (resolve intent "b"):
//     MVCC metadata @ b = {timestamp: 1000.0, txn: nil}

// Later, a reader at timestamp 1500.0 doing MVCCGet("a") sees:
//   metadata.txn is nil → no intent → read version at 1000.0 → "1"
```

## Walkthrough: an aborted transaction

```go
// Prior committed state:
//   MVCC version @ a@500.0 = "old"
//   MVCC metadata @ a       = {timestamp: 500.0, txn: nil}

tc, _ := txn.Begin(engine, clock, txn.SSI)
tc.Put([]byte("a"), []byte("new"))
//   MVCC version @ a@1000.0 = "new"    ← intent
//   MVCC metadata @ a       = {timestamp: 1000.0, txn: tc.ID}

tc.Abort()
//   Step 1: TxnRecord flipped to ABORTED.
//   Step 2: resolveIntents calls MVCCResolveWriteIntent(a, tc.ID, ABORTED):
//       → find previous version at 500.0
//       → delete the intent entry at 1000.0
//       → revert metadata to point at 500.0 ("old")

// Reader at 1500.0 sees "old".
```

## Walkthrough: a read-your-own-writes case

```go
tc, _ := txn.Begin(engine, clock, txn.SSI)
tc.Put([]byte("k"), []byte("hello"))

// Inside the same txn:
val, _ := tc.Get([]byte("k"))   // → "hello"
```

How does this work? `tc.Get` calls `MVCCGet(k, readTS, {Txn: &tc.txn.ID})`. MVCC sees metadata with an intent owned by `tc.txn.ID`. Because the `Txn` in `ReadOptions` matches, it reads the intent's version rather than returning `ErrWriteIntent`. Our own uncommitted writes are visible to us; foreign intents are not.

---

## What we didn't build (yet)

This post only covers the happy path: no conflicts, no pushes, no restarts. The coordinator currently:

- Propagates `ErrWriteIntent` to the caller without any retry logic
- Never pushes WriteTimestamp forward
- Doesn't check the timestamp cache
- Doesn't distinguish SI from SSI at commit time
- Has no uncertainty-window handling

Those are the next steps:

- **Step 3** — Timestamp cache (what did everyone else read recently?)
- **Step 4** — Write-write conflicts (priority fights)
- **Step 5** — Read-write conflicts and timestamp push
- **Step 6-7** — SI vs. SSI semantics at commit time
- **Step 8** — Restart machinery
- **Step 9** — Uncertainty window

Each one changes the happy-path code in small, targeted ways. The transaction record we built here stays the same — we're just giving the coordinator more ways to think about conflicts.

---

## Design choices & alternatives

Notes on the non-obvious decisions in this step, framed as "what else could we have done, and why didn't we?"

### 1. Record stored as an inline MVCC value vs. a separate metadata store

- **Chosen**: Inline MVCC value at `TxnRecordKey(id)` with `timestamp = 0`.
- **Alternative A**: A dedicated on-disk catalog (e.g., a separate file or table for transaction records).
- **Alternative B**: In-memory only, rebuilt from the WAL on crash.

**Why inline.** The record is a tiny mutable pointer, not versioned history. MVCC's inline path already gives us in-place update with crash-safety — reusing it costs nothing and means the record lives in the same storage engine as user data, so Get/Put calls on the record get the same WAL durability, compaction, and recovery semantics the rest of the system has. A separate store would add a second durability discipline to reason about. In-memory only would lose records across coordinator crashes and require complex reconstruction.

**Downside**: records are in the user keyspace (behind a reserved prefix). If we ever want to iterate them for GC, we have to know the prefix. That's fine — we already reserve `\x00` for system keys.

### 2. `\x00txn-` reserved prefix vs. separate physical keyspace

- **Chosen**: Prefix inside the single unified keyspace.
- **Alternative**: A separate engine instance or a dedicated column family.

**Why a prefix.** CockroachDB's fundamental design — and ours — is "everything is a single sorted map." SQL tables, indexes, metadata, transaction records, range descriptors, all the same keyspace, different prefixes. It's the abstraction that makes the rest of the system composable. A separate column family would fragment that. The leading `0x00` byte works because user keys by convention never start with null, so there's no collision risk.

### 3. JSON encoding for the record vs. Protobuf vs. hand-rolled binary

- **Chosen**: JSON, same as `MVCCMetadata`.
- **Alternative**: Protobuf (what CockroachDB uses).
- **Alternative**: Hand-rolled binary (smallest, fastest).

**Why JSON.** This is an educational project — readability wins over byte efficiency. I can dump a record with `hexdump` and actually see what it contains. The performance difference at M1/M2 scale is imperceptible. When we get to M3 (gRPC, protobuf for wire format), we'll likely migrate records to protobuf for consistency with message types — but that's an incremental swap, not a design constraint today.

### 4. Crypto/rand TxnID vs. UUID library vs. monotonic counter

- **Chosen**: `crypto/rand` into a `[16]byte`.
- **Alternative A**: `github.com/google/uuid`.
- **Alternative B**: A monotonic counter (atomic int64).

**Why crypto/rand.** 16 bytes of uniform randomness gives UUID-equivalent uniqueness with zero external dependencies. A counter would need a durable source (we'd be inventing ID allocation, which is a sub-problem unto itself) and would leak information about transaction volume/order. The UUID library would pin us to a single version format; rolling our own lets us change the encoding later without a migration.

### 5. Persist record after every Put/Delete vs. batched persistence

- **Chosen**: Flush after every write.
- **Alternative**: Batch record updates (flush every N writes, on commit, or on timer).

**Why per-write.** The record's `IntentKeys` list is the recovery anchor. An intent whose key isn't in any record is an orphan — no cleanup path can find it. Flushing after every write guarantees that any intent we've written is also tracked in the record. A batched approach would require a more careful ordering: we'd have to write-ahead-log the intent-key addition, or use a CockroachDB-style "write intent batching" scheme where the coordinator accumulates intents and flushes them together with the commit record. That's a real optimization but not a primitive we need yet.

**Cost**: O(writes) record flushes. For an educational project, that's fine. A production implementation would absolutely batch.

### 6. Record-flip first, then resolve intents (commit ordering)

- **Chosen**: Flip record to COMMITTED → persist → loop resolving intents.
- **Alternative**: Resolve intents first → flip record last.

**Why record-first.** If we flip last and crash mid-resolution, some intents are "committed" (resolved as such) and some are still PENDING, but the record still says PENDING. Readers encountering either one would get the wrong answer depending on which half of the work finished. With record-first, there's a single atomic point — the moment the COMMITTED write hits the engine — after which the transaction is unambiguously committed. Any unresolved intents are cleanup work that any reader can complete by consulting the record. This is the foundation Step 4's ghost-conflict handling depends on.

**This rule is not reorderable.** It's the core durability guarantee that makes the rest of the transaction layer work.

### 7. Defensive copy of intent keys

- **Chosen**: `AddIntentKey` copies the caller's slice.
- **Alternative**: Store the caller's slice directly (no copy).

**Why copy.** Go slices share backing arrays. If the caller reuses a buffer across `Put` calls (a common pattern to reduce allocation), the stored intent key would silently mutate. We'd commit the wrong key. Tested explicitly in `TestTransaction_AddIntentKey_CopiesSlice`. Trivial cost, eliminates a whole class of subtle bug.

### 8. Coordinator is not thread-safe vs. internally synchronized

- **Chosen**: Single-caller contract, no mutex.
- **Alternative**: Internal `sync.Mutex` on the coordinator.

**Why single-caller.** A transaction is a logical unit of work; multi-goroutine access to one transaction is exotic. CockroachDB's real `TxnCoordSender` is more elaborate because it fans writes out to multiple ranges in parallel, but at the user-facing level, one transaction is driven by one caller. Adding a mutex would suggest otherwise and hide bugs where callers accidentally share a coordinator. Explicit contract > implicit protection.

---

## Takeaways

1. **The transaction record is the atomic commit point.** Flipping the status to COMMITTED is what makes a transaction "committed." Intent resolution is cleanup, and any reader encountering an unresolved intent can finish the cleanup themselves by looking up the record.
2. **Inline MVCC values are exactly right for mutable pointers.** The record isn't versioned history — it's state that mutates through a small state machine. Storing it at `timestamp = 0` gives us in-place updates with no overhead.
3. **Persist the record after every write.** The record is the recovery anchor. An intent whose key isn't listed in any record is an orphan — no one will clean it up.
4. **Reserved key prefixes keep system data out of user space.** The `\x00txn-` prefix means transaction records live in a namespace user keys can't collide with. We'll reuse this trick for range descriptors and meta1/meta2 later.
5. **Begin allocates everything up front.** TxnID, timestamps, priority — all of them come from Begin so the record can be durably written before the first user operation. That ordering means there's never a moment when the coordinator exists but the record doesn't.

