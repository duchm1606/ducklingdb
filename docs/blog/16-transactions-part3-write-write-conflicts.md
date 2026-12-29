# Transactions, Part 3 — Write-Write Conflict Resolution

When two transactions try to write to the same key, one of them has to lose. This post covers Step 4 of the M2 roadmap: the priority-based arbitration rule CockroachDB uses, the "ghost conflict" cases where the blocker isn't actually alive, and the upgrade to `WriteIntentError` that makes it all possible.

---

## What "conflict" really means here

When Step 2's `Put` called `mvcc.MVCCPut` with our TxnID and there was already an intent from a different transaction, MVCC returned `ErrWriteIntent`. Step 2 propagated that error up to the caller and called it a day.

That's not good enough for a real transaction system. "Error" is not the same as "retry this when conditions change." A correct coordinator has to answer: **is the blocker actually alive, and if so, should we lose or force them to lose?**

Step 4 adds that decision. On every `Put` or `Delete` that hits an intent, we:

1. Extract the blocker's TxnID from the error.
2. Load the blocker's transaction record.
3. Decide what to do based on the record's status and our relative priorities.

Three of the four outcomes are cleanups that let us retry immediately. Only one causes us to give up and bubble a retry error to the caller.

---

## Upgrade: a structured `WriteIntentError`

Before we can look up the blocker, we need to know *who* they are. The old `ErrWriteIntent` was a bare sentinel — no payload. The first move is turning it into a structured error that carries the blocker's identity:

```go
type WriteIntentError struct {
    Key       []byte
    TxnID     TxnID
    Timestamp hlc.Timestamp
}

func (e *WriteIntentError) Error() string {
    return fmt.Sprintf("mvcc: write intent on %q by txn %x at %s", ...)
}

// Is makes errors.Is(err, ErrWriteIntent) keep working.
func (e *WriteIntentError) Is(target error) bool {
    return target == ErrWriteIntent
}
```

Two compatibility tricks worth noting:

- **`ErrWriteIntent` is kept as a sentinel.** Existing `errors.Is(err, ErrWriteIntent)` call sites continue to match because `WriteIntentError.Is` reports equality with the sentinel.
- **Callers who need details use `errors.As`.** The coordinator does `errors.As(err, &wi)` to extract the struct.

This gives us the upgrade path: old code stays correct, new code has the data it needs.

---

## The four outcomes

When the coordinator hits a foreign intent, it reads the blocker's record. The record is the single source of truth we built in Step 2 — flipping it is the atomic commit point, so whatever status it reports is authoritative.

| Blocker's record | What the intent really is | What the coordinator does |
|---|---|---|
| COMMITTED | A committed value that nobody finalized yet | Finalize the intent → committed, retry our write |
| ABORTED | Garbage from a dead transaction | Finalize → aborted (delete it), retry our write |
| Missing | Effectively aborted (never persisted / GC'd) | Same as ABORTED |
| PENDING + our priority > theirs | A real in-flight txn we can beat | Abort them, finalize → aborted, retry |
| PENDING + our priority ≤ theirs | A real in-flight txn we can't beat | Return `TxnRetryError` — caller restarts us |

The key insight: **we retry our own write in four of the five cases**. Only the last case — "we lose the priority fight" — surfaces an error to the caller. All other cases look like a transient obstacle that we clear and then proceed.

### The retry loop

To make "retry our write" concrete, `writeLocked` gained a bounded loop:

```go
for range maxWriteIntentResolutions {
    err := mvcc.MVCCPut(...)
    if err == nil { break }

    intentErr := extractWriteIntent(err)
    if intentErr == nil {
        return err   // non-intent error, propagate
    }

    retry, resolveErr := tc.resolveForeignIntent(intentErr)
    if resolveErr != nil {
        return resolveErr
    }
    if !retry {
        // The resolve path already returned the TxnRetryError; we just
        // never reach this in practice.
        return fmt.Errorf("unexpected non-retry with nil error")
    }
    // Loop around and retry the MVCC write.
}
```

**Why bounded?** In a healthy system the loop terminates in 1–2 iterations — clean up one intent, retry, succeed. If it doesn't, something is wrong (a bug, a storage quirk) and we prefer an error message over an infinite hang. `maxWriteIntentResolutions = 8` is more than enough headroom; anything past that is pathological.

### The "ghost conflict" case

The most educational case is **COMMITTED**. Here's the scenario:

1. Txn A writes an intent at key X.
2. Txn A's coordinator flips the record to COMMITTED.
3. Txn A's coordinator *crashes* before calling `MVCCResolveWriteIntent` on the intent.
4. Txn B comes along and tries to write X.

B's MVCC call hits A's intent and returns a `WriteIntentError`. B reads A's record → COMMITTED. B now knows: A's intent is really a committed value. B does the cleanup A never got to do — calling `MVCCResolveWriteIntent(key, A.ID, TxnCommitted, A.WriteTimestamp)`. That finalizes A's intent to a committed version at the right timestamp. Then B retries its own write.

This is why the rule from Step 2 matters so much: **the record flip is the commit point, intent resolution is cleanup**. Any participant can finish the cleanup. A's own coordinator is not special. B can do A's cleanup and then do its own work, and the system stays correct.

The ABORTED case is the mirror image. A crashed before aborting its intent, the record says ABORTED, B cleans up the orphan intent, retries.

### The priority fight

If the record is PENDING, the blocker is *actually* alive. Now we compare priorities:

```go
if tc.txn.Priority > blocker.Priority {
    abortBlocker(blocker)
    finalizeForeignIntent(... aborted ...)
    retry = true
}
```

We abort the blocker by flipping their record to ABORTED — in-place update of the inline MVCC value. Then we resolve the intent we saw. We don't walk the blocker's full `IntentKeys` list to clean up every intent they ever wrote. Those are left for future transactions to discover and clean up on demand.

This **lazy intent cleanup** is a cockroach-style simplification. Walking the full intent list would require the coordinator to do work proportional to the aborted transaction's write footprint. Instead, we pay the cleanup cost only when we encounter an intent that actually gets in someone's way — the intents the aborted transaction wrote to keys nobody else touches just sit there until GC or until another transaction bumps into them. Either way, they're never visible to readers (the record says ABORTED) and eventually get reclaimed.

### On a tie: the current transaction loses

When priorities are equal, the current transaction (the one asking) always loses:

```go
return false, &TxnRetryError{SuggestedMinPri: blocker.Priority + 1, ...}
```

Why? Because if both sides were willing to abort the other on a tie, they'd abort each other in a mutual kill and neither would make progress. "Current txn loses" is asymmetric enough to break the tie deterministically. On restart, our priority bumps up; next time we're the higher-priority side and we win.

That bump-on-restart pattern is Step 8. For now we just return the retry error and let the caller handle it.

---

## Walkthrough: the crashed-commit scenario

Let's walk through the full flow for the "ghost conflict" case to see all the pieces interact.

**Setup:** Txn A is about to crash partway through Commit.

```
Step 1: A writes an intent at key "x" at timestamp t=10.
  engine:
    TxnRecord(A) = {status: PENDING, writeTS: 10, intents: ["x"]}
    metadata(x) = {txn: A, txnTS: 10}
    version(x, t=10) = "A's value"

Step 2: A flips its record to COMMITTED.
  TxnRecord(A) = {status: COMMITTED, writeTS: 10, intents: ["x"]}

Step 3: A crashes before calling MVCCResolveWriteIntent("x", ...).
  ← metadata(x) still has txn=A (the intent is unresolved)
```

**Now B arrives.**

```
B.Begin() at t=20.
B.Put("x", "B's value")
  → MVCCPut(x, t=20, "B's value", B.ID)
    ← returns WriteIntentError{TxnID: A, Key: "x", Timestamp: 10}

  → resolveForeignIntent(intentErr)
    → LoadTxnRecord(A) → {status: COMMITTED, writeTS: 10}
    → finalizeForeignIntent(x, A, TxnCommitted, t=10)
      → MVCCResolveWriteIntent(x, A, TxnCommitted, t=10)
        ← metadata(x).txn = nil    (intent cleared)
        ← A's value is now a committed version at t=10
    → return (retry=true, nil)

  → loop around, retry MVCCPut(x, t=20, "B's value", B.ID)
    ← succeeds; metadata(x).txn = B, version(x, t=20) = "B's value"
```

B's `Put` returns without error. The caller never saw a conflict happened. Under the hood, B:

1. Discovered the intent
2. Looked up A's record and saw A committed
3. Finalized A's intent (the cleanup A never got to do)
4. Did its own write

All transparent to the application.

---

## Walkthrough: the priority fight

**Setup:** Txn A has priority 10 and holds an intent. Txn B has priority 100 and wants to write the same key.

```
A.Begin() at t=10, priority 10
A.Put("x", "A's value")
  → metadata(x) = {txn: A, txnTS: 10}, version(x, t=10) = "A's value"
  (A is still PENDING, has not committed)

B.Begin() at t=20, priority 100
B.Put("x", "B's value")
  → MVCCPut(...) → WriteIntentError{TxnID: A, ...}

  → resolveForeignIntent
    → LoadTxnRecord(A) → {status: PENDING, priority: 10}
    → B.Priority (100) > A.Priority (10) → B wins
    → abortBlocker(A):
        flip TxnRecord(A).Status = ABORTED
    → finalizeForeignIntent(x, A, TxnAborted, {})
        → MVCCResolveWriteIntent strips A's intent from metadata(x) and
          deletes the intent entry, reverting to any prior committed version
    → return (retry=true, nil)

  → retry MVCCPut(x, t=20, "B's value", B.ID)
    → succeeds
```

If A's coordinator later tries to `Put` or `Commit`, it'll check its own record (well — actually it won't, since Step 2's coordinator doesn't re-read its own record). **This is a real issue for Step 8.** Currently A's local `tc.txn` is still stale; A thinks it's PENDING. When A eventually Commits, it'll write the commit record... but MVCC resolution will fail because all of A's intents are gone. Step 8's `RunTransaction` wrapper will handle this by re-reading the record before committing and converting `ABORTED` into a restart.

For now, tests manually handle this by not calling `Commit()` on the aborted txn.

---

## Why the coordinator is the one doing the cleanup

You might wonder: in the "ghost conflict" case, why is B finalizing A's intent? That feels weird — B is doing A's work. Shouldn't some cleanup daemon handle it?

CockroachDB's answer (and ours): **coordinators that encounter a foreign intent are best-positioned to clean it up.** They already have the key, the blocker's TxnID, and the reason to care. A separate cleanup daemon would need to periodically scan for orphans and do redundant work. On-demand cleanup amortizes the cost across the transactions that actually notice.

The alternative — leaving orphans for later — would mean every subsequent reader of the key would pay the cost of looking up A's record and seeing COMMITTED or ABORTED. That's wasted work repeated forever. Finalizing once resolves it for everyone.

It also means the blocker's own `IntentKeys` list doesn't need to be walked. We clean up the intents we run into; the rest get cleaned up lazily. This is a good fit for a distributed system — no central coordinator has to enumerate and touch every intent.

---

## What we haven't done yet

Step 4 only handles **write-write** conflicts. Three gaps remain:

1. **Read-write conflicts** — a reader encountering an intent, or a writer encountering a newer committed value. That's Step 5.
2. **Timestamp cache integration** — a writer whose timestamp is below a cached read needs to be pushed. That's also Step 5.
3. **Restart handling** — when our Put returns `TxnRetryError`, somebody has to actually *restart* the transaction with a bumped priority. Step 8.

The current coordinator returns `TxnRetryError` and considers itself done. The `SuggestedMinPri` field on the error is a hint for Step 8's `RunTransaction` wrapper, which will construct a new coordinator with the bumped priority and replay the user's closure.

---

## Design choices & alternatives

### 1. Structured error wrapping sentinel vs. replacing the sentinel

- **Chosen**: `WriteIntentError` struct with an `Is()` method that matches the `ErrWriteIntent` sentinel.
- **Alternative A**: Delete the sentinel, force all callers to `errors.As`.
- **Alternative B**: Stuff the TxnID into a global side-channel (e.g., a package-level thread-local).

**Why wrap the sentinel.** Callers fall into two groups: those who only care *that* a write-intent happened (test assertions, top-level error checks), and those who need the blocker's identity (the conflict resolver). The first group is better served by `errors.Is(err, ErrWriteIntent)` — concise, familiar idiom. The second group uses `errors.As(err, &wi)`. Wrapping lets both idioms work simultaneously. Breaking the sentinel would force a migration of every test and caller with no functional benefit.

**The `Is()` method is the key trick.** Without it, `errors.Is(err, ErrWriteIntent)` would stop matching because the returned value is no longer the sentinel itself. Implementing `Is` on the struct says "match me against this sentinel too."

### 2. Bounded retry loop vs. unbounded

- **Chosen**: `maxWriteIntentResolutions = 8`.
- **Alternative**: Loop forever until success or a retry error.

**Why bounded.** In a healthy system, the loop terminates in 1–2 iterations — resolve one ghost intent, retry, succeed. If we're at iteration 8 and still hitting the same intent, something is wrong: a bug in the resolution logic, a storage quirk that's eating resolves, or a pathological contention pattern. Returning a visible error beats an infinite hang. The bound is arbitrary but generous; we could set it to 16 or 32 with the same reasoning.

**Unbounded loops are a debugging trap.** You notice the symptom (hung process) long after the actual fault happened. A bounded loop with a clear error message gives you a stack trace at the right moment.

### 3. Tie → current txn loses (asymmetric) vs. symmetric abort

- **Chosen**: On equal priority, the current transaction returns `TxnRetryError`. The holder keeps their intent.
- **Alternative**: Both abort → whoever starts over first wins.
- **Alternative**: Both block → deadlock detection catches circular waits.

**Why current-loses asymmetry.** A symmetric rule would have two equal-priority peers willing to abort each other. Since both run their own resolveForeignIntent independently, they'd each decide "I should abort the other" at roughly the same time — both get aborted, neither makes progress. Livelock.

The asymmetric rule breaks the symmetry cleanly: whoever arrives second backs off. The restart bumps the loser's priority, so next time they come back with higher priority and win. No coordination required.

Blocking-with-deadlock-detection is what traditional lock-based databases do (Postgres, MySQL). It requires a wait-for graph and cycle-detection code. Abort-and-retry is strictly simpler and fits better with the optimistic / MVCC model — we're already assuming conflicts are rare, so restarts are cheap.

### 4. Lazy intent cleanup vs. walking the full `IntentKeys` list

- **Chosen**: When winning a priority fight, flip the blocker's record and resolve *only* the intent in front of us.
- **Alternative**: On abort, enumerate the blocker's `IntentKeys` and resolve every one.

**Why lazy.** Walking the full list means work proportional to the blocker's write footprint, done by the winner. A large aborted transaction would stall the winner for a long time. Lazy cleanup spreads that cost: any future coordinator that touches one of the stale intents pays for cleanup of *that one* intent. No one ever pays the full cost at once.

**It also works without cooperation.** A central cleanup daemon would need to periodically scan for orphaned intents. Lazy cleanup requires no separate process — it's a natural side effect of normal transaction traffic. The only downside is that intents on cold keys (never re-accessed) stay around until MVCC GC reclaims them, but since they're marked via the ABORTED record, no reader ever sees them as live.

### 5. Missing record treated as ABORTED vs. PENDING

- **Chosen**: No record = treat as aborted, clean up the intent.
- **Alternative**: No record = assume PENDING, wait / fight priority.

**Why aborted.** A record is missing for one of two reasons: the coordinator died before `Begin` finished persisting it (very early death), or the record was GC'd after a terminal status. In neither case is the transaction actually alive. Treating "missing" as aborted lets us clean up orphans proactively.

The PENDING interpretation would leave orphan intents blocking other writers forever — nobody can beat a record that doesn't exist (no priority to compare). We'd need a separate GC path to reclaim them. Treating missing as aborted folds that GC into the normal conflict-resolution path.

**This is safe** because the record is written synchronously during `Begin`, before any `Put` or `Delete` can happen. If there's an intent but no record, the intent is definitely stale.

### 6. Any coordinator finalizes any transaction's intents vs. central cleanup

- **Chosen**: Coordinators clean up whatever they encounter.
- **Alternative**: A background GC process periodically scans for unresolved intents and finalizes them.

**Why decentralized.** Background GC would need to know the status of every transaction, periodically scan the full MVCC metadata namespace, and do redundant work (re-resolving intents that no one's going to touch anyway). Decentralized cleanup has three wins:

1. **Zero coordination cost.** No separate process, no scheduling.
2. **Pay only for the work that matters.** Intents on keys nobody reads again can sit there; MVCC GC reclaims them eventually.
3. **Immediate correctness.** A reader that encounters a stale intent fixes it on the spot rather than potentially getting blocked waiting for GC to catch up.

**The record is what makes this possible.** Without a globally-reachable truth about transaction status, B couldn't safely finalize A's intents — it might guess wrong about whether A is alive. With the record, B can always check.

### 7. Abort only flips the record, doesn't revoke the session

- **Chosen**: `abortBlocker` writes ABORTED to the record. The blocker's own coordinator (if it's still alive) isn't notified.
- **Alternative**: Send a cancellation to the blocker's goroutine / coordinator.

**Why just the record.** We have no handle on the blocker's goroutine — they might be on a different node in a distributed setting, or in a different process on a single node. The record is the only universally-reachable point of coordination. Flipping it is sufficient: the next time the blocker's coordinator tries to do *anything* (another Put, a Commit), it will (in Step 8) re-read its own record, see ABORTED, and convert into a restart. Its stale in-memory `tc.txn` becomes irrelevant.

This is related to the single-node vs. distributed design: the record-as-truth rule generalizes to a cluster where no one participant can reach out and kill another. Flipping a byte in shared storage is the lingua franca.

---

## Takeaways

1. **An intent + a record tells you everything.** The record is the source of truth. Any coordinator that meets an intent can find out what it really means and act accordingly.

2. **Most "conflicts" are ghosts.** The COMMITTED and ABORTED cases are cleanups, not real conflicts. Only PENDING is a real fight.

3. **Priority breaks ties deterministically.** Without it, two equal-willed transactions could abort each other forever. With it, exactly one wins, and the loser's retry bumps its priority so it's more likely to win next time.

4. **Lazy intent cleanup scales better than eager cleanup.** Don't walk the aborted transaction's full intent list. Let future transactions clean up intents as they hit them.

5. **Any coordinator can do any other transaction's finalization work.** The record makes coordinators fungible. If A died mid-commit, B can finish A's cleanup and then do its own job. No central coordinator required.

Step 5 is next — read-write conflicts and the timestamp cache integration. That's where `Put` learns to push its own timestamp past cached reads, and readers learn to push a blocker's commit timestamp forward.
