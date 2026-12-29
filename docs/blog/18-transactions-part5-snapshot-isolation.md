# Transactions, Part 5 — Snapshot Isolation and the Commit-Time Decision

Step 5 gave us the machinery to push timestamps around when conflicts arise. This step decides what those pushes *mean* at commit time. Under **Snapshot Isolation (SI)**, a pushed `WriteTimestamp` is accepted and the transaction commits at the pushed value. This is the simpler of the two isolation levels — simpler in code, simpler in semantics, and crucially: it permits an anomaly called *write skew*. This post shows what SI is, why the push-commit rule is elegant, and why that same elegance opens the write-skew door.

---

## The question SI answers

Throughout Steps 4 and 5 we kept encountering situations where a transaction's `WriteTimestamp` moved forward:

- A reader pushed our commit timestamp past their read (Step 5)
- A committed version above our write made us bump (`WriteTooOldError`, Step 5)
- The timestamp cache told us to push past a completed read (Step 5)
- A priority fight aborted us (Step 4) — this is different, it kills us outright

Until now, the coordinator just silently updated `tc.txn.WriteTimestamp` and carried on. At commit time, what should happen?

There are exactly two legitimate answers:

1. **Commit at the pushed timestamp.** Whatever `WriteTimestamp` ended up being, that's our commit point.
2. **Refuse to commit, force restart.** The push moved us past our read snapshot; our view of the world is inconsistent with the commit point we'd have to land at.

That's the SI-vs-SSI question. SI picks the first answer, SSI picks the second. Both are valid isolation levels; both show up in real databases. This post is the SI case.

---

## The SI contract

> A pushed WriteTimestamp is fine. Commit at whatever timestamp we ended up at.

Concretely:

```go
case SI:
    return nil   // no check — any WriteTimestamp ≥ ReadTimestamp is acceptable
```

That's the whole rule. The rest of the commit path is unchanged: flip the record to COMMITTED, resolve intents at `tc.txn.WriteTimestamp` (which may have moved), return success.

### Why is this OK?

Reads happened at `ReadTimestamp`. Writes land at `WriteTimestamp ≥ ReadTimestamp`. From a point-in-time viewpoint:

- Anyone reading at `t < ReadTimestamp` sees neither the reads nor the writes — irrelevant.
- Anyone reading at `ReadTimestamp ≤ t < WriteTimestamp` sees the data this transaction read from (pre-transaction state). Consistent snapshot.
- Anyone reading at `t ≥ WriteTimestamp` sees our commits. Consistent snapshot.

No one sees a partial mess. The reader at `t = 150` does not see our writes committed at `t = 200`, but it does see a self-consistent snapshot — the same one we read from.

So SI provides *snapshot consistency*: every reader sees a coherent point-in-time view of the database. The price is that two SI transactions can interact in a way that violates invariants *across* their snapshots. That interaction is write skew.

---

## Write skew: the anomaly SI permits

Classic example: two accounts with an invariant "sum ≥ 0."

```
Initial state: x = 10, y = 10. Invariant: x + y ≥ 0.

Txn A (SI, ReadTs = 100):
  Read x  → 10
  Read y  → 10
  sum = 20 ≥ 0 ✓
  Write x = -5  (decision based on snapshot at T=100)

Txn B (SI, ReadTs = 100, concurrent with A):
  Read x  → 10   (A's intent is invisible to B's read at T=100; for this example,
                  assume they read at different snapshot points and push past)
  Read y  → 10
  sum = 20 ≥ 0 ✓
  Write y = -8  (decision based on B's snapshot)

Both commit. Final state: x = -5, y = -8. Sum = -13.
```

Each transaction checked the invariant in its snapshot and wrote consistent-with-that-snapshot data. The combined effect breaks the invariant. Neither transaction did anything wrong *individually*.

Why does MVCC not catch this? Because neither transaction wrote a key the *other* read. A wrote x, B wrote y. No read-write conflict occurs on the same key, so no push is triggered, no retry surfaces. Both commits go through cleanly.

**Write skew is the cost of SI's permissiveness.** Step 7's SSI rule catches it at commit time by refusing commits when the read snapshot has diverged from the commit point.

### Is write skew a problem?

Depends on the application. Most OLTP workloads don't have invariants spanning multiple keys; their writes are naturally serializable. For those, SI is perfect — it avoids restarts, keeps throughput high, and has no observable anomaly.

Applications that *do* maintain cross-key invariants (billing, inventory, scheduling) need SSI, or need to wrap those invariants in explicit locking (e.g., `SELECT ... FOR UPDATE` in SQL). CockroachDB uses SSI as the default for exactly this reason: most real applications have some cross-key invariant somewhere.

My test `TestSI_AllowsWriteSkew` reproduces the anomaly with x=10, y=10, both writes committing to 0, final state violating sum ≥ 20.

---

## Picking up external changes at commit time

Here's a subtle point Step 6 had to fix: the coordinator's *in-memory* `tc.txn` might be stale.

Recall Step 5's reader-push path: when a reader encountered our intent, it loaded our record, bumped `WriteTimestamp`, and persisted the update. Our own coordinator never saw that push. Its in-memory `tc.txn.WriteTimestamp` still holds the original value.

If Commit uses the stale in-memory timestamp, two things go wrong:
1. We'd commit at the wrong (lower) timestamp, undoing the reader's push.
2. Intent resolution would pass the wrong commit timestamp to `MVCCResolveWriteIntent`, rewriting the intent at the lower timestamp — which wouldn't match the push that was already applied to the physical intent.

The fix is mechanical: **re-read the record before committing.**

```go
func (tc *TxnCoordSender) refreshRecord() error {
    persisted, found, err := LoadTxnRecord(tc.engine, tc.txn.ID)
    if err != nil { return err }
    if !found { return nil }
    tc.txn.Status = persisted.Status
    tc.txn.WriteTimestamp = persisted.WriteTimestamp
    tc.txn.Priority = persisted.Priority
    return nil
}
```

Commit calls this first. If the persisted record says ABORTED, we surface a retry error (another transaction won a priority fight against us). If it says COMMITTED... that's impossible unless something has gone weirdly wrong. Otherwise, the fresh `WriteTimestamp` and `Priority` become authoritative.

**What's still in-memory-only after the refresh?** `IntentKeys`. The in-memory list is updated on every `Put` and the record is flushed after each write, so in steady state the persisted list matches the in-memory one. Refreshing would needlessly load/re-set it, so we skip that field.

---

## The new Commit flow

Step 6 replaces Step 2's simple flip-and-resolve with a five-phase flow:

```go
func (tc *TxnCoordSender) Commit() error {
    // 1. Refresh from the persisted record.
    if err := tc.refreshRecord(); err != nil { return err }

    // 2. Detect an external abort.
    if tc.txn.Status == TxnAborted {
        return &TxnRetryError{...}
    }

    // 3. Isolation-level check.
    if err := tc.checkCommitIsolation(); err != nil { return err }

    // 4. Flip record → COMMITTED (atomic commit point).
    tc.txn.Status = TxnCommitted
    if err := tc.writeTxnRecord(); err != nil { return err }

    // 5. Resolve intents at the final WriteTimestamp.
    return tc.resolveIntents(mvcc.TxnCommitted, tc.txn.WriteTimestamp)
}
```

Phase 1 (refresh) and phase 3 (isolation check) are new; phases 4–5 are the original commit mechanic. Phase 2 (abort detection) is a natural consequence of phase 1 and requires only a status check.

Abort gets the same refresh step for symmetry — if someone else already aborted us, re-aborting is idempotent; the status is already ABORTED and our intent-resolution loop runs against the same set of intents either way.

---

## Walkthrough: SI accepts a push

Let's trace a full SI commit with a push.

**Setup.** Key `k` has a committed version at T=9_000_000_000 (far future — imagine another node's write replicated to us).

**Txn starts at T=1000.**

```
SI Txn, ReadTs=1000, WriteTs=1000, priority=42

Put(k, "ours"):
  → MVCCPut(k, 1000, "ours", txnID)
    ← WriteTooOldError{Existing: 9_000_000_000, Requested: 1000}

  → writeLocked: bumpWriteTimestampTo(9_000_000_001)
  → tc.txn.WriteTimestamp = 9_000_000_001

  → retry MVCCPut(k, 9_000_000_001, "ours", txnID)
    ← intent written at 9_000_000_001

  → writeTxnRecord()
     ← persisted: {status: PENDING, WriteTs: 9_000_000_001, intents: ["k"]}
```

The coordinator now holds an intent at a timestamp far above `ReadTimestamp`. Under SSI, this would be fatal. Under SI:

```
Commit():
  → refreshRecord()  — nothing changed externally, picks up own writes
  → Status = PENDING ✓
  → checkCommitIsolation()
     SI → return nil   ← the key line
  → tc.txn.Status = TxnCommitted
  → writeTxnRecord()
     ← persisted: {status: COMMITTED, WriteTs: 9_000_000_001, intents: ["k"]}
  → resolveIntents(TxnCommitted, 9_000_000_001)
     → MVCCResolveWriteIntent(k, txnID, Committed, 9_000_000_001)
        ← intent finalized at 9_000_000_001
```

Post-commit, a read at timestamp T returns:
- T ≥ 9_000_000_002 → "ours" (our committed value)
- T < 9_000_000_001 → some older state (if any existed) or not-found
- T == 9_000_000_001 → "ours" or "future" depending on seed order; the value with higher logical counter wins. In practice the push used `Next()`, so our commit lands strictly after the existing version.

The transaction succeeded. No restart needed.

---

## Design choices & alternatives

### 1. Refresh from the persisted record before every commit vs. trust in-memory state

- **Chosen**: Re-read the record on Commit (and Abort) before deciding anything.
- **Alternative A**: Trust in-memory state; require other transactions to *notify* us when they push.
- **Alternative B**: Use a callback / subscription mechanism where pushes update our coordinator directly.

**Why refresh.** The in-memory coordinator and the persisted record are logically the same object, but only the record is authoritative. Any external modification (push, abort) lands in the record first. Pulling state from the authoritative source at the decision point is simpler than propagating changes back through callbacks or notifications. It's one extra read per commit — in a workload doing ~1 commit per Put, that's minor.

Notifications would require every coordinator to register with some pub/sub on the record key, and every modifier to push updates. That's fine for a single-node system but gets tricky distributed: which node owns the notification channel? Refresh is stateless and works the same locally or distributed.

### 2. SI accepts pushed commits vs. always restart on push

- **Chosen**: SI accepts any `WriteTimestamp ≥ ReadTimestamp`.
- **Alternative**: Always restart on push (this would actually be SSI).

**Why accept.** SI's whole selling point is *fewer restarts*. A restart re-runs the entire transaction, which is expensive if the transaction did many reads or computations. Write skew is the price. Workloads without cross-key invariants (or with invariants protected by locking) get cheap commits with no observable anomaly.

The decision is ultimately a tradeoff: SSI has stronger guarantees at the cost of more retries; SI has weaker guarantees with less retry overhead. Databases typically let the user choose per-transaction.

### 3. Commit-time isolation check vs. per-operation isolation check

- **Chosen**: Single check at the top of Commit.
- **Alternative**: Check at every Put — fail fast if isolation requirement is already violated.

**Why commit-time.** At commit time we know the final `WriteTimestamp`. Earlier in the transaction, the push hasn't happened yet and any check would pass. Checking at every Put would just be a no-op until the final push, then fail at the same logical point. Doing the check once at Commit is simpler and produces the same outcome.

The only case where a per-operation check would fire earlier is if the push happened mid-transaction — but the push could happen after the last operation but before Commit (external reader pushing us while we sit idle). Commit-time check catches this naturally; per-op would miss it. So commit-time is strictly better.

### 4. Return `TxnRetryError` on external abort vs. silently fail

- **Chosen**: Return a structured retry error with the txnID and reason.
- **Alternative**: Return a generic error.

**Why structured.** Step 8's `RunTransaction` wrapper inspects errors to decide whether to retry. A `TxnRetryError` tells the wrapper "restart with a fresh coordinator and maybe a bumped priority." A generic error would require string matching or type-switching in the wrapper. Keeping the error structured makes Step 8's code trivially clear.

The reason string ("transaction was aborted by another coordinator") is human-readable for logging without duplicating information the structured fields already hold.

### 5. Merge only authoritative fields on refresh vs. full replacement

- **Chosen**: `refreshRecord` copies only Status, WriteTimestamp, Priority from the persisted record.
- **Alternative**: Replace `tc.txn` entirely with the persisted copy.

**Why selective merge.** IntentKeys is built up on each Put; the coordinator's in-memory list is what `resolveIntents` walks at Commit. Wholesale replacement would reset that list from the record — which should match, but any transient race (we just added a key but haven't persisted yet) could lose the entry. Merging only the fields others can modify is more robust.

It's also documentation: the fields we merge are exactly the ones other transactions can change via conflict resolution. A reader of the code sees which fields are "shared" vs "private to the coordinator."

### 6. SSI check included in Step 6 vs. deferred to Step 7

- **Chosen**: Wire both SI and SSI branches of `checkCommitIsolation` now; validate SSI behavior in Step 7.
- **Alternative**: Leave SSI as a TODO branch that returns nil.

**Why both now.** The check is a two-line switch; separating it would mean editing the same function twice in consecutive steps. Writing both branches together makes the contrast explicit — "SI accepts; SSI refuses" reads as one coherent rule with two cases, not as an incomplete implementation. The tests validate SI now and SSI next, but the code expresses the complete policy.

Educational note: splitting across steps would be appropriate for beginners learning the mental model one branch at a time. For Duc's audience (and for the blog's "design choices" framing), seeing both branches together is more illuminating.

### 7. Abort also refreshes the record vs. Abort skips refresh

- **Chosen**: Both Commit and Abort call `refreshRecord` before proceeding.
- **Alternative**: Abort is simpler; no need to refresh — we're going to the same terminal state anyway.

**Why refresh on Abort.** Symmetry is one reason. More importantly: if we were externally aborted (priority fight), refresh surfaces that fact. Our Abort() then flows through normally — the status stays ABORTED, intents are cleaned up, no error bubbles up. Skipping refresh would mean our Abort() writes a fresh ABORTED record that's functionally identical, but we'd miss any `LastHeartbeat` or push updates. Refresh is cheap, consistent, and leaves no edge cases.

---

## What's next

Step 7 adds tests that specifically exercise SSI restart behavior (the branch we wired up in `checkCommitIsolation`). It also adds the priority-based resolution for "reader vs. older intent under SSI," where SSI reads may choose not to push the blocker if it's lower priority.

Step 8 is the `RunTransaction` wrapper that consumes `TxnRetryError` — running the transaction in a loop, bumping priority on each retry. That's what turns raw retry errors into the clean closure-based API that callers use.

---

## Takeaways

1. **SI is the "push is fine" rule at commit time.** Any `WriteTimestamp ≥ ReadTimestamp` commits successfully. That simplicity is its whole value proposition.

2. **Write skew is the price.** Two SI transactions that read overlapping data and write disjoint data can both commit in a state that violates cross-key invariants. If your app has such invariants, use SSI or explicit locking.

3. **The coordinator's in-memory state becomes stale.** Other transactions push our record; we must re-read before committing. `refreshRecord` is the fix.

4. **The atomic commit point didn't move.** Step 6 added pre-checks (refresh + isolation) but the actual commit is still the single write that flips the record to COMMITTED. That rule from Step 2 is invariant across the entire transaction layer.

5. **Selective merge on refresh preserves local state.** We pull in Status/WriteTimestamp/Priority from the record — the fields others can modify — but keep IntentKeys as our local working list. Cleaner than wholesale replacement.

6. **SI and SSI share the same Commit path.** Only one line differs (the isolation check). The whole push-and-commit mechanism is isolation-level-agnostic — isolation is just a policy knob.
