# Transactions — Capstone: The Complete M2 Story

M2 is done. Ten steps, eight blogs, and roughly 2,500 lines of new code built a single-node ACID transaction system on top of M1's MVCC and HLC layers. This post is the capstone: the full picture, the correctness guarantees we ended up with, the gaps we discovered, and what M3/M4 will add on top.

---

## What we built

```
┌─────────────────────────────────────────────┐
│      RunTransaction (closure wrapper)       │  Step 8
├─────────────────────────────────────────────┤
│    TxnCoordSender (coordinator lifecycle)   │  Step 2
│         Begin / Get / Put / Delete /        │
│              Commit / Abort                 │
├─────────────────────────────────────────────┤
│  Conflict resolution (priority arbitration) │  Steps 4, 7
│      Write-write · Read-SSI-writer          │
│        Push · Ghost cleanup                 │
├─────────────────────────────────────────────┤
│      Timestamp Cache (push safety net)      │  Step 3
├─────────────────────────────────────────────┤
│ Isolation-level check (SI accept / SSI fail)│  Steps 6, 7
├─────────────────────────────────────────────┤
│           Transaction record                │  Step 1
│    (atomic commit point, inline MVCC value) │
├─────────────────────────────────────────────┤
│  MVCC primitives (extended for transactions)│  Steps 4, 5, 9
│  WriteIntentError · WriteTooOldError        │
│  UncertaintyError · MVCCPushIntent          │
├─────────────────────────────────────────────┤
│        MVCC + HLC (from M1)                 │
│  Versions · Intents · Metadata · Timestamps │
└─────────────────────────────────────────────┘
```

Every layer above MVCC is new in M2. Together they give us:

- **ACID transactions** — atomic commit (via the record flip), consistency (via SI/SSI checks), isolation (via MVCC + intents), durability (via WAL in M1).
- **Optimistic concurrency** — no blocking, no locks. Timestamps and priorities arbitrate conflicts.
- **Transparent retries** — `RunTransaction(engine, clock, opts, fn)` hides all the retry machinery.
- **Two isolation levels** — SSI (default, no anomalies) and SI (permits write skew, fewer retries).
- **Distributed-clock-ready** — uncertainty window handles future multi-node skew without code changes.

---

## The narrative: how the pieces compose

### A transaction's happy path

1. **Begin**: allocate TxnID, get timestamp from HLC, random priority, persist PENDING record.
2. **Get(key)**: read at `ReadTimestamp`; register in timestamp cache.
3. **Put(key, value)**: check cache (push WriteTimestamp if any reader saw it recently), write intent via MVCC, track in IntentKeys, persist updated record.
4. **Commit**: refresh record (pick up external changes), isolation check passes, flip record to COMMITTED (atomic commit point), resolve each intent to a committed version.

No conflicts, no retries. Straightforward.

### A transaction under contention

Same code path, but somewhere a conflict fires. Five response mechanisms, chosen by the type of conflict:

| Conflict | Mechanism | Result |
|---|---|---|
| `WriteIntentError` on Put | Priority fight with blocker | Abort blocker, retry OR return retry error |
| `WriteIntentError` on Get (SI blocker) | Push intent forward | Intent moves above our read, retry |
| `WriteIntentError` on Get (SSI blocker) | Priority fight | Same as write-write (blocker aborts or we restart) |
| `WriteTooOldError` on Put | Bump WriteTimestamp | Retry past the existing version |
| `UncertaintyError` on Get | Clock update + restart | Next attempt reads above the uncertain value |

All of these reduce to: **the conflict becomes a retry**. The wrapper absorbs the retry, bumps priority, loops. To the caller, it looks like the transaction took a few extra milliseconds.

### The magic: the record is the atomic commit point

Every Step 4/5/7 "ghost cleanup" scenario relies on this rule from Step 2:

> The transaction record is flipped to COMMITTED (or ABORTED) before intent resolution begins. That flip is the single atomic moment when the transaction becomes durable.

Three consequences fall out:

1. **Any coordinator can finalize any transaction's intents.** If A crashed mid-commit, B arrives, reads the intent, reads A's record (COMMITTED), finalizes the intent as committed. A's cleanup happens on-demand by whoever notices.

2. **A pushed writer doesn't block a reader.** Reader updates the writer's record and pushes the intent forward. Writer keeps running unaware; their next Commit sees the push (via `refreshRecord`) and decides according to isolation.

3. **External aborts are detectable.** If a higher-priority txn wins a fight against us, they flip our record to ABORTED. Our next Commit's `refreshRecord` sees ABORTED and returns a retry error.

This one rule — record-first, intents-after — is what makes the entire system converge without cross-coordinator coordination.

---

## Correctness: what we prove, what we don't

### What we guarantee

The integration tests in Step 10 demonstrate concrete correctness invariants:

1. **No zombie commits.** A transaction that fails (retry budget exhausted, business-logic error, abort) leaves *zero* state in the engine. Tested via the bank transfer sum invariant: even when 29 of 30 transfers fail, the total balance stays exactly `numAccounts * initialBal`. No phantom writes.

2. **Sum-of-operations = sum-of-successful-commits.** A counter incremented by N concurrent transactions ends at exactly the number of transactions that successfully committed. No lost updates (two txns both adding +1 to the same value both succeed), no duplicate updates (one logical txn contributing +2).

3. **Write skew permitted under SI, prevented under SSI.** Step 6's `TestSI_AllowsWriteSkew` reproduces the canonical anomaly; Step 7's SSI tests show the equivalent scenario forcing a restart.

4. **Read-your-own-writes inside a transaction.** Writing a value then reading it returns that value, regardless of other concurrent activity. Own intents are visible to the owning transaction.

5. **Snapshot consistency.** All reads within a transaction see a consistent point-in-time view (at `ReadTimestamp`). No torn reads.

### What we don't guarantee (yet)

**Liveness under sustained contention.** Priority bumping is `+1` per retry plus the blocker's suggestion. Under heavy contention on a hot key, priorities climb in lockstep toward `int32` max without any side ever decisively winning. The bank transfer test under 3-way concurrency sees up to 95% of transfers hit the retry budget.

This is not a correctness bug — failed transfers leave no state residue, so the sum invariant holds. But it's a real usability limitation: if your workload is highly contentious, many transactions will simply fail. CockroachDB's production solution uses exponential priority bumping with randomization, which converges far faster. Our `+1` bump is pedagogically clearer but not production-ready.

**Write throughput.** The package-level `mvccMu` serializes all MVCC read-modify-write operations. Every Put/Delete/Push/Resolve takes the global lock. That's correct — concurrent MVCC ops without serialization produced the "zombie commit" bug fixed in Step 10 — but it bottlenecks the engine to a single writer at a time at the MVCC layer. Per-key striped locks would be the obvious upgrade; we opted for simplicity.

**Clock skew on a single node.** The uncertainty window code (Step 9) only activates when `MaxTimestamp` is nonzero and there's an observed timestamp in the window. On single node with zero skew, it never fires. M4's distributed replicas will exercise it.

**Long-running transactions.** We don't track liveness via heartbeats. A hung coordinator leaves a PENDING record indefinitely; other txns would priority-fight that record forever. Production systems expire PENDING records after a heartbeat timeout. We'd need `LastHeartbeat` monitoring + an expiration mechanism — straightforward to add when needed.

---

## The bug Step 10 surfaced

Step 10's integration tests caught a real concurrency bug that every prior step missed: **concurrent `MVCCPushIntent` + `MVCCResolveWriteIntent` on the same intent produces "zombie" intents.**

The scenario:
1. Txn A writes an intent at key k, timestamp T.
2. Reader B calls `MVCCPushIntent(k, A, T')` (T' > T) concurrently with A's own `Commit` path.
3. B's push executes: read intent value, write at T', delete at T, update metadata.
4. Between B's write-at-T' and B's delete-at-T, A's commit runs `resolveCommit`: reads metadata (still says intent at T), rewrites at commit timestamp (which equals T, no push from A's view), clears intent from metadata.
5. B continues: deletes entry at T (but A's commit already put a committed value there!), writes metadata claiming intent still exists at T'.

End state: metadata points at an intent at T'; A's record says COMMITTED. A reader encountering this zombie intent would finalize it as committed at A's WriteTimestamp — creating a *new* committed value derived from the intent's content. Under repeated concurrent pressure, dozens of zombie commits would appear.

Unit tests never caught this because they never ran concurrent MVCC operations that interleaved at the right points. Only the integration test's 30-goroutine bank transfer — with hundreds of interleaved pushes and commits on the same key — hit the race.

**The fix**: a package-level `sync.Mutex` in the MVCC package wrapping every read-modify-write operation (`MVCCPut`, `MVCCDelete`, `MVCCPushIntent`, `MVCCResolveWriteIntent`). Coarse but correct. Reads (`MVCCGet`) stay lock-free since they don't mutate state.

This is a lesson worth carrying forward: **per-call atomicity isn't enough for multi-call operations.** The LSM engine guarantees that individual Puts/Deletes/Gets are atomic, but a sequence of them is not. Any system composing operations at a higher layer needs its own serialization discipline. MVCCPushIntent reads metadata, reads an entry, writes a new entry, deletes an old entry, writes metadata — five LSM ops, each atomic on its own, but the *sequence* has to be protected from concurrent `MVCCResolveWriteIntent` (which also walks metadata + entries).

---

## Code at a glance

After M2, the package structure:

```
internal/
├── kv/
│   ├── txn/
│   │   ├── txn.go              TxnStatus, IsolationLevel, Transaction record
│   │   ├── txn_key.go          TxnRecordKey (reserved prefix)
│   │   ├── coordinator.go      TxnCoordSender, Begin/Get/Put/Commit/Abort
│   │   ├── conflict.go         priority fights, intent push, error extraction
│   │   ├── runner.go           RunTransaction wrapper
│   │   └── *_test.go           63 unit + 7 integration tests
│   └── tscache/
│       ├── tscache.go          bounded read-timestamp cache
│       └── tscache_test.go     13 tests
└── storage/mvcc/               (extended in M2)
    ├── mvcc.go                 WriteIntentError, WriteTooOldError, UncertaintyError
    ├── intent.go               MVCCResolveWriteIntent, MVCCPushIntent
    └── ...                     (M1 files unchanged)
```

**Core numbers:**
- ~2,500 lines of production code added
- ~1,500 lines of test code
- 70+ unit tests + 7 integration tests, all passing
- 8 engineering blogs (Parts 1–8) + this capstone
- Zero new external dependencies (still only `stretchr/testify`)

**Execution cost:**
- Unit tests: ~1 second
- Integration tests: ~95 seconds (bank transfer dominates due to retry exhaustion)
- Full suite: ~100 seconds

---

## Design philosophy in retrospect

A few themes emerged that I'd like to surface:

### 1. Structured errors over sentinels

Every conflict got its own error type with a structured payload:
- `WriteIntentError{Key, TxnID, Timestamp}`
- `WriteTooOldError{Key, RequestedTs, ExistingTs}`
- `UncertaintyError{Key, ReadTs, MaxTs, ExistingTs}`
- `TxnRetryError{TxnID, Reason, SuggestedMinPri}`

Each one wraps a sentinel via `Is()` so `errors.Is(err, ErrWriteIntent)` keeps working. Callers use `errors.As` when they need the payload (e.g., which TxnID blocked us, which timestamp to push past).

The pattern paid off repeatedly. Step 4's conflict resolver needed the blocker's TxnID. Step 5's writer-push-past-committed needed the existing timestamp. Step 9's uncertainty needed the witnessed timestamp. All handled uniformly: `errors.As` extracts the payload, the coordinator acts on it.

### 2. The record is the truth

Every coordinator starts with its in-memory `tc.txn` matching the persisted record. The first Put (or any external push) can make them diverge. `refreshRecord` on Commit/Abort is what keeps the coordinator honest. Without it, we'd get all sorts of inconsistencies (commit at stale timestamp, miss an external abort, etc).

"The record is the atomic commit point, in-memory state is ephemeral" — if you remember one rule from M2, make it this one.

### 3. Decentralized cleanup

Nothing in M2 requires a central coordinator to be running. Ghost intents (from crashed coordinators) get cleaned up by whoever encounters them. Aborted txns' residual intents get resolved on demand. Push pressure propagates through record updates without notifications.

This matters enormously for M4's distributed world. No single node owns "garbage collection" of transactions — every node cleans up what it runs into. The design scales with the cluster.

### 4. Defer optimizations explicitly

Several optimizations that production databases have, we explicitly left out:
- **Epoch-based restarts** (vs. fresh TxnID) — noted in Step 8's design choices
- **Per-key striped MVCC locks** (vs. global mutex) — noted in Step 10
- **Exponential priority bumping** — noted in the throughput gap section above
- **Batched record updates** (vs. flush after every Put) — noted in Step 2
- **Interval-tree timestamp cache** (vs. per-key) — noted in Step 3
- **`CertainNodes` for uncertainty** — noted in Step 9

Each deferred optimization has a clear upgrade path. None of them block M3 or M4. That's the right kind of technical debt: well-understood, well-documented, upgrade-optional.

---

## What M3 and M4 add

**M3 — Networking & Cluster Discovery** plugs gRPC and gossip into the existing single-node system. Transaction records move from local engine to per-node engines; coordinators on different nodes reach each other via RPC. The transaction layer itself barely changes — `engine` becomes "local KV plus remote RPC," but the coordinator's logic stays the same.

**M4 — Raft + Ranges + Leases** is where things get interesting:
- Each range has a leaseholder who runs the coordinator's operations for keys in that range.
- The clock skew we built for is real: different nodes' HLCs can differ by up to `maxOffset`. Step 9's uncertainty check activates.
- Transaction records live on the leaseholder of the range containing their key. Coordinators routing writes to multiple ranges hit multiple leaseholders.
- Raft log replication makes every Put durable across 3 nodes. The "flip the record" commit becomes a Raft-replicated operation.

The good news: M2's abstractions hold up. `RunTransaction`'s closure API doesn't change. `Get`/`Put`/`Commit` stay the same. Only the `engine` becomes distributed. All the conflict resolution, push rules, isolation checks — unchanged.

---

## What it felt like to build

A few honest reflections:

**The record-as-truth rule emerged organically.** Step 2's walkthroughs of commit ordering made "record first, intents after" feel inevitable. Every subsequent step (4's ghost cleanup, 5's reader push, 6's external-push detection, 7's abort detection) leaned on the same rule. A single good design decision compounds.

**Integration tests matter.** Unit tests caught every small bug. The zombie-intent race was invisible to every unit test we wrote — it required dozens of concurrent operations on the same key to reproduce. Step 10's bank transfer test exposed it on the first run. We would have shipped with the bug otherwise.

**Priority-based arbitration is elegant but fragile.** It works beautifully for 2-3 concurrent transactions. It degrades ungracefully under 10+ concurrent transactions on the same key. The `+1` bump was a design choice for simplicity; production would need exponential bumps. The mechanism *is* correct; it just doesn't converge fast enough under load.

**Writing blogs in parallel with code is the right pace.** Each blog forced us to articulate the design decisions while they were fresh, which revealed several spots where the code was unclear (comments added). It also kept the scope bounded — if a feature couldn't be explained in one blog, it was probably too big for one step.

---

## Closing

M2 is complete. DucklingDB now has:

- **M1**: a durable, sorted, versioned KV engine.
- **M2**: transactions that turn that engine into an ACID database.

The next leap is networking (M3). After that, we go distributed (M4). That's when the real fun starts — when all this single-node machinery has to coordinate across real network partitions and real clock skew.

For now: 70+ tests green, 2,500 lines of code, 9 blog posts, one canonical bank transfer that never loses a penny even when 95% of its transfers fail to commit. M1 + M2 is a working foundation.

On to M3.
