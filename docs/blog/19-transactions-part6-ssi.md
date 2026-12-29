# Transactions, Part 6 — Serializable Snapshot Isolation

Step 6 wired the SSI rule into the commit path (`WriteTimestamp > ReadTimestamp` → restart). Step 7 fills in the last missing piece: **what happens when an SSI reader encounters a PENDING writer's intent?** The answer isn't "always push" — because pushing an SSI writer is effectively aborting them — and it isn't "always block." It's a priority fight, just like write-write conflicts in Step 4.

---

## The asymmetry that Step 5 hid

In Step 5 we wrote this rule for the reader's intent-resolution path:

```go
// PENDING: push the blocker past our read timestamp.
pushTo := tc.txn.ReadTimestamp.Next()
blocker.WriteTimestamp = pushTo
MVCCPushIntent(engine, key, blocker.ID, pushTo)
```

That works when the blocker is SI. The push moves the blocker's commit point up; SI happily commits at the new timestamp; everyone makes progress.

What about when the blocker is SSI? Push moves their `WriteTimestamp` past their `ReadTimestamp`. When they later call `Commit`, `checkCommitIsolation` (Step 6) sees the gap and returns `TxnRetryError`. **The reader has silently aborted the writer.**

This asymmetry is a problem. Imagine a long-running SSI writer with intents on 100 keys. Every subsequent reader that touches any of those keys will push the writer. Each push dooms the writer's upcoming commit. The writer restarts, re-acquires all 100 intents, and the process repeats — every reader keeps aborting them. The writer never finishes.

The fix is to arbitrate. When a reader would push an SSI writer into restart territory, treat the interaction as a priority fight. The higher-priority side wins:

- **Reader wins** → abort the writer (symmetric to Step 4's write-write: the loser's record is flipped to ABORTED; their intents are cleaned up lazily).
- **Writer wins** → the reader restarts with a bumped priority. The writer keeps their intent and the reader will eventually come back with enough priority to win.

---

## The four-way decision

Step 7's `handleReadIntent` now has four branches (previously three):

| Blocker state | Action |
|---|---|
| COMMITTED | Finalize intent as committed, retry read |
| ABORTED / missing | Finalize intent as aborted, retry read |
| **PENDING, push won't force restart** | Push the blocker, retry read *(the Step 5 path)* |
| **PENDING, push would force restart** | Priority fight *(new in Step 7)* |

The last two cases distinguish based on **whether the push would actually cross the blocker's `ReadTimestamp`**. Two conditions must both hold for a priority fight:

1. `blocker.Isolation == SSI`
2. `blocker.ReadTimestamp < pushTo`

If the blocker is SI, push freely — SI doesn't restart on push. If the blocker is SSI but their `ReadTimestamp` is already ≥ `pushTo` (they started later than us, say), the push wouldn't cross their read-snapshot line and they commit fine under SSI anyway. Only the intersection triggers the fight.

The critical expression in code:

```go
pushWouldForceRestart := blocker.Isolation == SSI &&
                         blocker.ReadTimestamp.Less(pushTo)
```

---

## Walkthrough: SSI reader beats SSI writer

**Setup.** SSI writer with low priority, at `ReadTs=700`, holding intent at key `k`. Then SSI reader arrives at `ReadTs=2_000_000_000` with high priority.

```
Writer (SSI, prio=5)
  ReadTs=700, WriteTs=700
  Put(k, "pending")   → intent at t=700

Reader (SSI, prio=1000)
  ReadTs=2_000_000_000
  Get(k)
    → MVCCGet returns WriteIntentError(TxnID=Writer, ts=700)
    → handleReadIntent
      → LoadTxnRecord(Writer) → {status: PENDING, Isolation: SSI,
                                  ReadTs: 700, WriteTs: 700, priority: 5}
      → pushTo = 2_000_000_001
      → pushWouldForceRestart = SSI && (700 < 2_000_000_001) = true
      → priority fight: reader (1000) > writer (5) → reader wins
      → abortBlocker(Writer)
        → writer's record flipped to ABORTED
      → finalizeForeignIntent(k, Writer.ID, TxnAborted, {})
        → MVCCResolveWriteIntent deletes the intent
        → metadata(k) reverts to the prior committed version (if any) or is removed
      → return retry=true
    → retry MVCCGet
      → metadata either points at prior committed version or is missing
      → returns the pre-intent value or ErrKeyNotFound
```

The writer's subsequent `Commit` call then sees an ABORTED record (Step 6's `refreshRecord` picks it up) and returns a `TxnRetryError`. The user's retry loop (Step 8) will restart the writer with a bumped priority — next time the writer will win.

---

## Walkthrough: SSI reader loses to SSI writer

Same scenario with priorities inverted.

```
Writer (SSI, prio=1000)  ← high priority now
  ReadTs=700, WriteTs=700, holds intent at k

Reader (SSI, prio=10)    ← low priority
  ReadTs=2_000_000_000
  Get(k)
    → WriteIntentError
    → handleReadIntent
      → blocker is PENDING SSI, pushWouldForceRestart = true
      → priority fight: reader (10) ≤ writer (1000) → reader loses
      → return (retry=false, *TxnRetryError{SuggestedMinPri: 1001})
    → Get() surfaces the retry error

// Reader's caller (Step 8's RunTransaction) will restart the reader
// with priority ≥ 1001. The writer's intent is untouched.
```

The writer's intent, record, and timestamps are unchanged. The reader backs off. Fair arbitration.

---

## Why not just always make the reader lose / always make the writer lose?

Two naive alternatives to consider and rule out:

**"Reader always wins" (always abort SSI writer).** This reverts us to the Step 5 behavior. Long-running SSI writers starve because every reader kills them.

**"Reader always loses" (SSI reader with an intent always restarts).** Then a high-volume reader workload can never make progress if even one low-priority writer holds an intent. And a spinning reader gives zero backpressure to the writer, who can keep holding intents indefinitely.

Priority-based arbitration gives both sides a chance. In expectation, half the conflicts go each way (with random priorities), and the loser's restart bumps their priority so they're more likely to win next time. Progress is statistically guaranteed.

---

## What's *not* a priority fight

Three cases that superficially look like "reader vs. SSI writer conflicts" but still take the safe-push path:

### 1. Blocker is SI

SI doesn't restart on push. There's no reason to arbitrate — the push is harmless to them. Low-priority SI blockers get pushed by low-priority readers; no one cares.

### 2. Blocker's `ReadTimestamp` is already ≥ our push target

If the blocker started much later than we did, their read snapshot may already be above the timestamp we'd push them to. In that case, the push is logically a no-op for SSI — their `WriteTimestamp` moves up but `WriteTimestamp ≤ ReadTimestamp` still holds. No restart triggered.

Example: reader at `ReadTs=100`, blocker at `ReadTs=2000`, blocker's `WriteTs=500`. Reader pushes blocker's `WriteTs` to `101`. Final state: blocker's `WriteTs=101`, `ReadTs=2000`. Commit check: `ReadTs < WriteTs` → false. No restart.

### 3. The push is backward

`MVCCPushIntent` is a no-op if `newTimestamp ≤ current intent TxnTimestamp`. The reader's push of a blocker who already sits above their read timestamp simply doesn't do anything, and both continue as if nothing happened.

All three cases fall through to the safe-push branch in `handleReadIntent`, preserving Step 5's behavior.

---

## The commit-time complement

Step 6's `checkCommitIsolation` already returns a retry error for SSI when `ReadTimestamp < WriteTimestamp`. In Step 7 that rule gets its full workout: every reader-push of an SSI writer moves them into restart territory, and their next `Commit` surfaces the expected `TxnRetryError`.

The `TestSSI_PushedWriter_RestartsOnCommit` test validates the full cycle end-to-end: Writer begins, writes an intent, gets pushed by a higher-priority reader (which aborts them), and then the writer's own `Commit` call detects the abort via `refreshRecord` and returns a retry error.

That end-to-end pattern — "each coordinator sees the effects of other coordinators through the persisted record" — is what makes the system coherent without cross-coordinator communication. Same pattern as Step 4 (ghost COMMITTED/ABORTED intents); Step 7 extends it to "external push caused my restart" cases.

---

## Design choices & alternatives

### 1. Priority fight for SSI reads vs. always push

- **Chosen**: SSI reader pushing SSI writer triggers a priority fight; loser restarts.
- **Alternative A**: Always push (Step 5 behavior) — simpler, but SSI writers starve.
- **Alternative B**: Reader always restarts on SSI intent — opposite starvation problem.

**Why priority.** Priority is the only mechanism we have that gives both sides a deterministic, statistically fair path to progress. It's the same rule we already use for write-write conflicts (Step 4), so the mental model is consistent. The only cost is that we need the blocker's isolation level and read timestamp, both of which the `Transaction` record already carries.

### 2. Check `blocker.ReadTimestamp < pushTo` before triggering fight

- **Chosen**: Only enter the priority-fight branch when the push would actually cross the blocker's `ReadTimestamp`.
- **Alternative**: Every SSI blocker triggers a priority fight.

**Why conditional.** The priority fight is a *necessary evil* to prevent starvation. When the push is logically a no-op for the blocker (they'd commit fine under SSI either way), arbitrating would add work with no benefit. The conditional check preserves the fast path: if the blocker won't be hurt, just push them.

This optimization also matters for correctness-of-reasoning. If every SSI blocker triggered a priority fight, readers would frequently lose to long-running SSI blockers even in cases where the push wouldn't have harmed the blocker — effectively blocking readers unnecessarily.

### 3. Abort the writer on reader-wins vs. just pushing

- **Chosen**: When the reader wins, flip the blocker's record to ABORTED and clean up the intent.
- **Alternative**: Push the writer anyway; let their Commit surface the restart error naturally.

**Why explicit abort.** We *know* the writer will restart under SSI if we push them. Pushing and waiting for their Commit to notice is two round trips (push + future commit check) instead of one (abort now). More importantly, an aborted record tells *other* coordinators (future readers of the same key) that the writer is dead, so they can clean up stragglers. A "pushed but not yet committed" writer looks alive until their own Commit runs.

Aborting eagerly means the system converges faster on a consistent state: the writer is known-dead, intents can be cleaned, new transactions can proceed immediately. Lazy abort would prolong the period of uncertain state.

### 4. Use the same `maxWriteIntentResolutions` bound for both paths

- **Chosen**: `Get`'s retry loop uses the same 8-iteration bound as `writeLocked`.
- **Alternative**: Separate bounds for read-side vs write-side resolution.

**Why shared.** The retry cases are the same — ghost cleanup + push/fight — and the pathological failure modes are the same. A separate tunable would add a knob nobody would ever adjust differently. One bound, one source of truth, less to reason about.

### 5. Read `blocker.ReadTimestamp` from the record vs. inferring from intent timestamp

- **Chosen**: `blocker.ReadTimestamp` comes from the persisted transaction record.
- **Alternative**: Use the intent's timestamp (`intentErr.Timestamp`) as a proxy for the blocker's read.

**Why read record.** The intent timestamp is the writer's `WriteTimestamp` at the time of the Put. Under Step 5, that may have been pushed away from the original `ReadTimestamp`. Relying on the intent timestamp would give us the wrong answer: a writer whose `WriteTimestamp` has been pushed but whose `ReadTimestamp` is still low would look "safe to push further" when actually we're about to double-doom them.

The record has the authoritative `ReadTimestamp`. The extra `LoadTxnRecord` call is already happening (we need the blocker's status), so adding two more field lookups costs nothing.

### 6. "Reader wins on tie" vs. "Current txn loses on tie"

- **Chosen**: Strictly greater priority wins (reader wins only if `reader.Priority > blocker.Priority`).
- **Alternative**: Reader wins on `≥` (ties go to the reader).

**Why strict greater.** This matches Step 4's write-write rule: current transaction loses on a tie. The symmetry matters — if we had different tie-breaking rules for reader-vs-writer and writer-vs-writer conflicts, reasoning about priority becomes harder. With consistent "strict greater wins," you can think about conflicts uniformly: "If my priority is strictly higher, I win; otherwise I restart with a bumped priority."

Current-loses-on-tie is also the deadlock-free rule. Two symmetric transactions trying to push each other never both abort — exactly one retreats.

### 7. No new fields on Transaction record

- **Chosen**: Reuse existing `Isolation`, `ReadTimestamp`, `Priority` fields for the SSI arbitration.
- **Alternative**: Add new fields tracking "last push pressure" or "SSI restart count."

**Why no additions.** The existing fields are sufficient. Adding more would increase record size and complicate reasoning. If Step 8's retry logic or a future feature needs more state, we'll add it then. Premature field additions tend to accumulate as dead weight.

---

## What's next

Step 8 builds the `RunTransaction` wrapper that consumes `TxnRetryError`. Right now a caller who gets a retry error has to manually: make a new coordinator with a bumped priority, replay the user's operations, deal with another possible retry. `RunTransaction` will take a closure that describes the transaction's logic and run it in a loop, handling retries transparently.

Step 9 (uncertainty window) is the stretch step. Step 10 is integration tests + final blog.

---

## Takeaways

1. **Pushing an SSI writer is effectively aborting them.** The push moves their `WriteTimestamp` past their `ReadTimestamp`; their next Commit sees the gap and restarts. Step 5's "always push" rule silently aborts SSI writers.

2. **Priority arbitration rescues us.** Reader vs. SSI writer conflicts become symmetric priority fights. Higher priority wins; loser restarts with a bumped priority. Deterministic progress.

3. **Not every SSI reader-vs-writer conflict is a fight.** If the blocker is SI, or the push wouldn't actually cross their `ReadTimestamp`, the safe push path is still correct. The fight triggers only when SSI restart would be the actual consequence.

4. **Eager abort on reader-wins beats lazy restart.** Flipping the writer's record to ABORTED immediately lets other coordinators clean up intents sooner. Waiting for the writer's Commit to notice would prolong uncertainty.

5. **One rule across conflict types.** Strict-greater-priority wins, current-txn-loses-on-tie applies to both write-write (Step 4) and read-SSI-writer conflicts (Step 7). The mental model stays consistent.

6. **No new record fields needed.** `Isolation`, `ReadTimestamp`, `Priority` — already on the `Transaction` record from Step 1 — are exactly the inputs SSI arbitration requires.
