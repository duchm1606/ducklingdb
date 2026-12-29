# M2 — Single-Node Transactions: Implementation Roadmap

Step-by-step guide for building DucklingDB's transaction layer. This sits directly on top of the MVCC + HLC foundation from M1, turning raw timestamped reads and writes into full ACID transactions with conflict resolution.

---

## How to Read This Document

Each step has:
- **Builds on** — prerequisite steps
- **SCOPE.md** — which feature IDs are covered
- **Concept** — the idea behind the component (why it exists)
- **What we build** — concrete types and functions
- **Files** — what to create in `internal/`
- **Verify** — how to prove the step works before moving on

> **Convention**: Same as M1 — we study CockroachDB's approach, understand the design, then write our own implementation following DucklingDB's package layout.

---

## Package Layout (target state after M2)

```
internal/
├── kv/
│   ├── txn/
│   │   ├── txn.go              # Transaction record + status (Step 1)
│   │   ├── txn_key.go          # Transaction record key encoding (Step 1)
│   │   ├── coordinator.go      # TxnCoordSender — lifecycle manager (Step 2)
│   │   ├── conflict.go         # Conflict resolution strategies (Steps 4–5)
│   │   └── coordinator_test.go
│   └── tscache/
│       ├── tscache.go          # Timestamp cache (Step 3)
│       └── tscache_test.go
├── storage/                    # (M1 — unchanged)
│   ├── engine.go
│   ├── lsm/
│   └── mvcc/
└── util/
    └── hlc/                    # (M1 — unchanged)
```

---

## Dependency Graph

```
Step 1 (Transaction Record)
  └─▸ Step 2 (Lifecycle: Begin/Get/Put/Commit/Abort)
        ├─▸ Step 3 (Timestamp Cache)
        │     └─▸ Step 5 (Read-Write Conflicts + Timestamp Push)
        │           ├─▸ Step 6 (SI Isolation)
        │           │     └─▸ Step 7 (SSI Isolation)
        │           └─▸ Step 8 (Restart & Abort Machinery)
        └─▸ Step 4 (Write-Write Conflict)
              └─▸ Step 5

Step 9 (Uncertainty Window) — after Step 7
Step 10 (Integration Tests + Blog) — after all above
```

---

## Step 1 — Transaction Record

| | |
|---|---|
| **Builds on** | M1 (MVCC inline values, TxnID type) |
| **SCOPE.md** | M2.1 |

### Concept

Every transaction in CockroachDB has a **transaction record** — a durable data structure stored in the KV engine itself. It's the single source of truth for "is this transaction still alive, committed, or aborted?" Other transactions encountering intents look up this record to decide what to do.

The record is stored as an **inline MVCC value** (timestamp=0) at a well-known key derived from the TxnID. This means it doesn't participate in versioning — there's exactly one record per transaction, updated in place.

### What we build

```go
// internal/kv/txn/txn.go

type TxnStatus int
const (
    TxnPending   TxnStatus = iota
    TxnCommitted
    TxnAborted
)

type IsolationLevel int
const (
    SSI IsolationLevel = iota   // Serializable Snapshot Isolation (default)
    SI                          // Snapshot Isolation
)

type Transaction struct {
    ID             mvcc.TxnID       // Unique identifier (UUID-sized)
    Status         TxnStatus
    Isolation      IsolationLevel
    ReadTimestamp   hlc.Timestamp   // Snapshot point — reads see data as of this time
    WriteTimestamp  hlc.Timestamp   // Candidate commit timestamp (may be pushed forward)
    MaxTimestamp    hlc.Timestamp   // ReadTimestamp + maxOffset (uncertainty window upper bound)
    Priority       int32           // Random; higher priority wins conflicts
    IntentKeys     [][]byte        // Keys where this txn has outstanding intents
    LastHeartbeat  hlc.Timestamp   // Liveness indicator
}
```

```go
// internal/kv/txn/txn_key.go

// TxnRecordKey returns the engine key where this transaction's record is stored.
// Format: \x00txn-<txnID>
func TxnRecordKey(txnID mvcc.TxnID) []byte

// Encode/Decode for the Transaction record (JSON for simplicity)
func (t *Transaction) Encode() ([]byte, error)
func DecodeTransaction(data []byte) (Transaction, error)
```

**Files**: `internal/kv/txn/txn.go`, `internal/kv/txn/txn_key.go`, `internal/kv/txn/txn_test.go`

**Verify**:
- Round-trip encode/decode of Transaction record
- TxnRecordKey produces a unique, deterministic key per TxnID
- Store a transaction record as an inline MVCC value, read it back

---

## Step 2 — Transaction Lifecycle (Happy Path)

| | |
|---|---|
| **Builds on** | Step 1 |
| **SCOPE.md** | M2.2, M2.3 |

### Concept

The `TxnCoordSender` is the coordinator that manages a transaction's lifecycle. It's what a caller interacts with: begin a transaction, do reads and writes, then commit or abort. Under the hood, it delegates to MVCC operations and tracks the transaction's state.

On the **happy path** (no conflicts):
1. `Begin()` → allocate TxnID, get timestamp from HLC, write PENDING record
2. `Get(key)` → `MVCCGet(engine, key, readTimestamp, {Txn: txnID})`
3. `Put(key, value)` → `MVCCPut(engine, key, writeTimestamp, value, &txnID)` + track in IntentKeys
4. `Commit()` → update record to COMMITTED → resolve all intents (mark as committed)
5. `Abort()` → update record to ABORTED → resolve all intents (delete them)

### What we build

```go
// internal/kv/txn/coordinator.go

type TxnCoordSender struct {
    engine  storage.Engine
    clock   *hlc.Clock
    txn     Transaction
    tscache *tscache.Cache   // wired in Step 3
}

func Begin(engine storage.Engine, clock *hlc.Clock, iso IsolationLevel) (*TxnCoordSender, error)
func (tc *TxnCoordSender) Get(key []byte) ([]byte, error)
func (tc *TxnCoordSender) Put(key, value []byte) error
func (tc *TxnCoordSender) Delete(key []byte) error
func (tc *TxnCoordSender) Commit() error
func (tc *TxnCoordSender) Abort() error

// Internal: persist the transaction record as an inline MVCC value
func (tc *TxnCoordSender) writeTxnRecord() error
```

**Files**: `internal/kv/txn/coordinator.go`, `internal/kv/txn/coordinator_test.go`

**Verify**:
- Begin → Put 3 keys → Commit → all 3 keys readable by a plain MVCCGet at the commit timestamp
- Begin → Put 2 keys → Abort → neither key is readable (intents cleaned up)
- Transaction record exists in the engine after Begin, updated after Commit/Abort

---

## Step 3 — Timestamp Cache

| | |
|---|---|
| **Builds on** | Step 2 |
| **SCOPE.md** | M2.4 |

### Concept

The timestamp cache answers the question: *"Has any transaction already read this key at a timestamp newer than my write?"*

If yes, writing at an older timestamp would violate the read's snapshot — the reader already saw "no value" or an older value. So the writer's timestamp must be **pushed forward** past the reader's timestamp.

It's a bounded in-memory cache. Entries are evicted by age (the low-water mark). Any key whose read timestamp falls below the low-water mark is assumed to have been read at the low-water mark (conservative but safe).

### What we build

```go
// internal/kv/tscache/tscache.go

type Cache struct {
    mu       sync.Mutex
    reads    map[string]hlc.Timestamp  // key → latest read timestamp
    lowWater hlc.Timestamp             // floor: evicted entries assumed read at this time
    maxSize  int                       // max entries before eviction
}

func New(maxSize int) *Cache
func (c *Cache) Add(key []byte, timestamp hlc.Timestamp)
func (c *Cache) GetMax(key []byte) hlc.Timestamp
```

**Files**: `internal/kv/tscache/tscache.go`, `internal/kv/tscache/tscache_test.go`

**Verify**:
- Add a read at ts=10, GetMax returns 10
- Add reads at ts=10 and ts=20 for the same key, GetMax returns 20
- Eviction: fill cache beyond maxSize, oldest entries evicted, lowWater advances
- GetMax for an unknown key returns lowWater (conservative)

---

## Step 4 — Write-Write Conflict Resolution

| | |
|---|---|
| **Builds on** | Step 2 |
| **SCOPE.md** | M2.7 |

### Concept

When transaction B tries to write a key that transaction A already has an intent on, we have a **write-write conflict**. Someone has to lose.

CockroachDB resolves this with **priority-based arbitration**:
- Higher priority wins → the loser is aborted
- Equal priority → the current transaction backs off (waits or retries)

The losing transaction's record is updated to ABORTED, and its intents are cleaned up. The winner proceeds as if the loser never existed.

### What we build

```go
// internal/kv/txn/conflict.go

// TxnConflictError is returned when a transaction hits a conflict it can't resolve locally.
type TxnConflictError struct {
    TxnID  mvcc.TxnID
    Key    []byte
    Reason string
}

// HandleWriteIntentError is called when MVCCPut returns ErrWriteIntent.
// It reads the blocking transaction's record, compares priorities, and either:
//   - Aborts the blocker (if we have higher priority) and retries the write
//   - Returns an error indicating our transaction should restart
func (tc *TxnCoordSender) HandleWriteIntentError(key []byte, blockerTxnID mvcc.TxnID) error
```

**Files**: `internal/kv/txn/conflict.go`, `internal/kv/txn/conflict_test.go`

**Verify**:
- Txn A (priority=5) writes key X. Txn B (priority=10) writes key X → A is aborted, B succeeds
- Txn A (priority=10) writes key X. Txn B (priority=5) writes key X → B gets a restart error
- After aborting A, A's intent on key X is cleaned up

---

## Step 5 — Read-Write Conflicts + Timestamp Push

| | |
|---|---|
| **Builds on** | Steps 3, 4 |
| **SCOPE.md** | M2.5, M2.8, M2.9 |

### Concept

Three scenarios where a transaction's write timestamp gets **pushed forward**:

1. **Writer vs. timestamp cache** (M2.9): Transaction tries to write key X at ts=10, but the timestamp cache says "someone already read X at ts=15." The write must happen at ts>15 to not invalidate that read.

2. **Writer vs. newer committed value** (M2.8): Transaction tries to write key X at ts=10, but a committed value exists at ts=15. The write timestamp must be pushed past ts=15.

3. **Reader vs. older intent** (M2.5): A reader encounters a pending intent from another transaction. Instead of blocking, the reader can **push the writer's commit timestamp** forward so the intent becomes "in the future" relative to the read.

In all cases, the transaction's `WriteTimestamp` is updated. Whether this causes a restart depends on the isolation level (Step 6/7).

### What we build

```go
// Additions to coordinator.go and conflict.go

// checkTimestampCache is called before every write.
// If the key was read at a newer timestamp, push WriteTimestamp forward.
func (tc *TxnCoordSender) checkTimestampCache(key []byte) bool  // returns true if pushed

// HandleReadIntentError is called when MVCCGet encounters another txn's intent.
// Attempts to push the writer's commit timestamp forward.
func (tc *TxnCoordSender) HandleReadIntentError(key []byte, blockerTxnID mvcc.TxnID) error
```

**Files**: Update `conflict.go`, `coordinator.go`

**Verify**:
- Write at ts=10, but timestamp cache has ts=15 for that key → WriteTimestamp pushed to >15
- Write at ts=10, committed value exists at ts=15 → WriteTimestamp pushed to >15
- Reader at ts=20 encounters intent at ts=10 → writer's commit timestamp pushed to >20

---

## Step 6 — Snapshot Isolation (SI)

| | |
|---|---|
| **Builds on** | Step 5 |
| **SCOPE.md** | M2.11 |

### Concept

Under **Snapshot Isolation**, a transaction reads from a consistent snapshot (its `ReadTimestamp`) and writes at its `WriteTimestamp`. The key property: **a pushed WriteTimestamp is OK.**

If conflict resolution pushes the write timestamp forward, the transaction still commits successfully. This means SI allows **write skew** anomalies (two transactions read overlapping data, make disjoint writes based on stale reads, and both commit).

SI is simpler and faster than SSI — no restarts due to timestamp pushes.

### What we build

- Wire timestamp cache checks into `Put()` and `Delete()`
- On `Commit()`: if `WriteTimestamp` was pushed and isolation is SI → **commit anyway**
- Update the transaction record with the final `WriteTimestamp` before resolving intents

**Files**: Update `coordinator.go`

**Verify**:
- SI transaction: write timestamp pushed from 10 → 20 → transaction still commits at ts=20
- After commit, the value is visible at ts=20 but not at ts=15
- Write skew scenario: two SI transactions both read key A and key B, each writes one → both commit (skew allowed)

---

## Step 7 — Serializable Snapshot Isolation (SSI)

| | |
|---|---|
| **Builds on** | Steps 5, 6 |
| **SCOPE.md** | M2.6, M2.12 |

### Concept

**SSI** closes the write-skew loophole. The rule is simple: if `WriteTimestamp` has been pushed beyond `ReadTimestamp` at commit time, the transaction **must restart**. This means the snapshot the transaction read from is no longer consistent with the timestamp it would commit at.

For reader vs. older intent under SSI: priority comparison decides who wins. Higher-priority reader pushes the writer; lower-priority reader retries with bumped priority.

SSI is the default isolation level in CockroachDB and in DucklingDB.

### What we build

- On `Commit()`: if `WriteTimestamp > ReadTimestamp` and isolation is SSI → **return a restart error**
- Reader vs. intent under SSI: priority-based resolution

**Files**: Update `coordinator.go`, `conflict.go`

**Verify**:
- SSI transaction: write timestamp pushed from 10 → 20 → transaction **fails to commit**, returns restart error
- SSI reader (priority=10) encounters intent from SSI writer (priority=5) → writer pushed
- SSI reader (priority=5) encounters intent from SSI writer (priority=10) → reader retries

---

## Step 8 — Transaction Restart & Abort Machinery

| | |
|---|---|
| **Builds on** | Steps 4–7 |
| **SCOPE.md** | M2.13, M2.14 |

### Concept

When a transaction is told to restart (due to SSI push, write-write conflict, etc.), it needs to:

1. **Restart** (same TxnID): Bump priority so it's less likely to lose again. Get a new read timestamp. Re-execute all operations. Stale intents from the prior run are overwritten during re-execution.

2. **Abort** (by another transaction): The aborted transaction cannot reuse its intents. The next attempt must run as a completely new transaction with a new TxnID.

The distinction matters: a restart is "same transaction, try again." An abort is "you're dead, start over."

### What we build

```go
// RetryError signals that the caller should retry the transaction.
type RetryError struct {
    TxnID    mvcc.TxnID
    Reason   string
    NewPriority int32         // suggested priority for retry
}

// Restart resets the coordinator for a new attempt with the same TxnID.
func (tc *TxnCoordSender) Restart() error

// RunTransaction is the user-facing API that handles retries automatically.
func RunTransaction(engine storage.Engine, clock *hlc.Clock, iso IsolationLevel,
    fn func(txn *TxnCoordSender) error) error
```

The `RunTransaction` wrapper is the idiomatic API — the caller provides a closure, and the framework handles retries transparently.

**Files**: Update `coordinator.go`, add retry logic

**Verify**:
- SSI transaction pushed → restart with bumped priority → second attempt commits
- Write-write conflict → loser restarts with higher priority → wins on retry
- RunTransaction retries up to N times, then returns a permanent error
- Aborted transaction starts fresh with a new TxnID

---

## Step 9 — Uncertainty Window (Stretch)

| | |
|---|---|
| **Builds on** | Step 7 |
| **SCOPE.md** | M2.10 |

### Concept

In a distributed system, two nodes' clocks can differ by up to `maxOffset`. When a reader on Node A encounters a value written by Node B with a timestamp in the **uncertainty window** `[readTimestamp, readTimestamp + maxOffset]`, it can't tell if the write happened before or after the read.

CockroachDB's solution: restart the transaction with `readTimestamp` bumped past the uncertain value's timestamp, and mark Node B as "certain" (no more uncertainty restarts for values from that node).

This is fundamentally a distributed concern, but we lay the groundwork on a single node so M4 can plug in directly.

### What we build

```go
// UncertaintyError signals a read hit a value in the uncertainty window.
type UncertaintyError struct {
    ExistingTimestamp hlc.Timestamp
    MaxTimestamp      hlc.Timestamp
}

// Transaction gains a CertainNodes set — nodes we've already restarted for
type Transaction struct {
    // ... existing fields ...
    CertainNodes map[int32]struct{}  // NodeIDs marked certain after uncertainty restart
}
```

**Files**: Update `coordinator.go`, `txn.go`

**Verify**:
- Read at ts=100 with maxOffset=50, encounters value at ts=130 (within [100,150]) → uncertainty restart
- After restart, same node's values in the window no longer trigger restart (node marked certain)
- Value at ts=160 (outside [100,150]) → no uncertainty error, normal miss

---

## Step 10 — Integration Tests + Engineering Blog

| | |
|---|---|
| **Builds on** | All above |
| **SCOPE.md** | M2 verification checklist |

### What we build

**Integration tests** (from SCOPE.md verification):
- [ ] Two concurrent transactions write to the same key — one commits, the other correctly restarts or aborts
- [ ] SSI transaction whose commit timestamp was pushed → correctly restarts
- [ ] SI transaction whose commit timestamp was pushed → correctly commits (write skew allowed)
- [ ] Reader pushing a writer's timestamp → writer sees the push at commit time
- [ ] 100 concurrent random transactions on a shared key set → no serializability violations
- [ ] `go test ./internal/kv/...` — all pass

**Engineering blog**: `docs/blog/14-transactions.md`
- Walkthrough of the transaction lifecycle
- Conflict resolution with examples
- SI vs. SSI with the write-skew scenario
- Code traces through each conflict path

**Files**: `internal/kv/txn/integration_test.go`, `docs/blog/14-transactions.md`

---

## Summary Table

| Step | Component | SCOPE IDs | Package |
|------|-----------|-----------|---------|
| 1 | Transaction Record | M2.1 | `internal/kv/txn` |
| 2 | Transaction Lifecycle | M2.2, M2.3 | `internal/kv/txn` |
| 3 | Timestamp Cache | M2.4 | `internal/kv/tscache` |
| 4 | Write-Write Conflict | M2.7 | `internal/kv/txn` |
| 5 | Read-Write Conflicts + Push | M2.5, M2.8, M2.9 | `internal/kv/txn` |
| 6 | SI Isolation | M2.11 | `internal/kv/txn` |
| 7 | SSI Isolation | M2.6, M2.12 | `internal/kv/txn` |
| 8 | Restart & Abort | M2.13, M2.14 | `internal/kv/txn` |
| 9 | Uncertainty Window | M2.10 | `internal/kv/txn` |
| 10 | Integration Tests + Blog | — | `internal/kv/txn` |
