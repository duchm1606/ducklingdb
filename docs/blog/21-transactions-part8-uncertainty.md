# Transactions, Part 8 — The Uncertainty Window

This step builds the mechanism that keeps reads correct under distributed clock skew — even though we're still running on a single node where no skew exists. The point is to have the machinery ready for M4, when distributed replicas arrive with imperfect clocks. On a single node with zero skew, the check never fires; the code stays dormant. Once we have multi-node traffic, it activates without further changes.

---

## The problem uncertainty solves

Picture two nodes with clocks slightly off:

```
Node A (wall clock ticks forward 5ms fast)
Node B (wall clock is correct)

Real time: 12:00:00.000
  Node A's clock shows: 12:00:00.005  ← 5ms ahead
  Node B's clock shows: 12:00:00.000
```

Suppose at real time `12:00:00.001`, I do the following:
1. On **Node A**, a client writes key X. Timestamp assigned: `12:00:00.006` (A's clock + HLC bump).
2. On **Node B**, a different client starts a transaction. `ReadTimestamp` = `12:00:00.001` (B's clock).

The write on A happened **before** the transaction on B started in real time. But by timestamps, A's write at `t=12:00:00.006` is *after* B's read at `t=12:00:00.001`. If B's transaction queries key X, MVCC says "nothing at or before your read timestamp" → `ErrKeyNotFound`.

But the write *actually happened before us in real time*. A subsequent read from B's session (later, at say `t=12:00:00.010`) would see the write. The same logical operation returns different results depending on when you ask — that's the anomaly.

This isn't a bug in MVCC; MVCC is doing exactly what it should with the timestamps it's given. The problem is that **timestamps alone don't capture causality across nodes with skewed clocks**. HLC is designed to capture *logical* causality (via the Update mechanism) but it can't create causality out of thin air — if two events happened on nodes that never communicated, HLC has no way to order them except by wall-clock.

---

## The uncertainty window

HLC has a configured `maxOffset`: the bound on how far apart any two nodes' clocks can be. If `maxOffset = 250ms`, then for any timestamp `t`, a write with timestamp `t' ∈ (t, t+250ms]` *might* have happened before `t` in real time — we can't tell from timestamps alone.

This defines the **uncertainty window** for a reader at `ReadTimestamp`:

```
uncertainty_window = (ReadTimestamp, ReadTimestamp + maxOffset]
```

Any committed value with timestamp in this window is ambiguous.

Two options:
1. **Treat the window as "didn't happen yet"** → `ErrKeyNotFound`. Fast and incorrect (see the example above).
2. **Treat the window as "I don't know"** → return an error; force a restart past the uncertain value.

Production databases pick option 2. We pick option 2.

---

## The restart mechanism

When MVCCGet finds a value with timestamp `vt` where `ReadTimestamp < vt ≤ MaxTimestamp`, it returns:

```go
type UncertaintyError struct {
    Key               []byte
    ReadTimestamp     hlc.Timestamp
    MaxTimestamp      hlc.Timestamp
    ExistingTimestamp hlc.Timestamp  // vt
}
```

The wrapper catches it:

```go
if unc := extractUncertaintyError(fnErr); unc != nil {
    clock.Update(unc.ExistingTimestamp)   // advance clock past vt
    _ = tc.Abort()
    continue                               // retry with fresh timestamps
}
```

`clock.Update(vt)` is the critical line. It guarantees the next `clock.Now()` returns something strictly greater than `vt`. So when the retry's `Begin` takes a fresh `ReadTimestamp` via `clock.Now()`, that timestamp is past the uncertain value. MVCCGet on the retry sees the value as a normal-visible committed version, not as uncertain.

---

## Why intent handling still runs first

`MVCCGet` does the uncertainty check *after* the intent-visibility check. Order matters:

```go
// 1. If there's a visible foreign intent, return WriteIntentError.
if meta.HasIntent() && intentVisible && !ownIntent {
    return nil, WriteIntentError{...}
}

// 2. Otherwise, if the newest version is in the uncertainty window,
//    return UncertaintyError.
if !opts.MaxTimestamp.IsEmpty() && ReadTS < meta.Timestamp && meta.Timestamp <= MaxTS {
    if !ownIntent {
        return nil, UncertaintyError{...}
    }
}
```

Why not check uncertainty first?

Because the intent might be **our own**, in which case we should just read it — no conflict, no uncertainty. An own-intent at a timestamp in the uncertainty window is not a problem; we see our own writes regardless of timestamps.

Also, a *foreign* intent in the window is handled by the coordinator's `handleReadIntent` path: that path pushes the intent forward (or triggers a priority fight for SSI). After the push, the intent's timestamp is above `MaxTimestamp`, and the uncertainty check falls through naturally. If we returned uncertainty first, we'd short-circuit the push logic.

### The exclusion of our own intent

```go
ownIntent := meta.HasIntent() && opts.Txn != nil && *opts.Txn == *meta.Txn
if !ownIntent {
    return nil, newUncertaintyError(...)
}
```

If `meta` is our own intent, we skip the uncertainty check. Without this guard, we'd restart ourselves because of our own write — an infinite loop. The guard is small but load-bearing.

---

## What happens on single node

Single-node, the clock has no skew:

- `clock.Now()` is always ≥ any previously-returned timestamp (HLC monotonicity).
- `clock.Update(remote)` doesn't advance beyond the current state (no remote is newer than our local state, because there is no remote).
- Any committed value was written at a timestamp ≤ `clock.Now()` at write time, which is ≤ `clock.Now()` at read time.

So a read at `ReadTimestamp` cannot see a committed value at a higher timestamp — the check condition `ReadTimestamp < vt` is never true under normal operation. The uncertainty code is dead.

Our tests synthesize the condition by calling `MVCCPut` with a hand-crafted future timestamp. That simulates "a write from another node with a faster clock" — exactly the M4 scenario.

On M4, replicated writes arrive at a node from other nodes. If another node's clock was running ahead, those writes land at timestamps above our local `clock.Now()`. A transaction started locally might read at a timestamp below those writes, and the uncertainty check fires.

---

## Walkthrough: single-node simulation

```go
manual := hlc.NewManualClock(1_000_000_000)        // 1s
clock := hlc.NewClock(manual, 250*time.Millisecond) // maxOffset 250ms

// Seed: committed write at 1.1s — within the uncertainty window of reads at 1s.
mvcc.MVCCPut(engine, "k", ts(1_100_000_000), "v", nil)

RunTransaction(engine, clock, opts, func(tc *TxnCoordSender) error {
    // Attempt 1:
    //   ReadTimestamp = 1.0s  (from clock.Now())
    //   MaxTimestamp  = 1.25s  (ReadTimestamp + maxOffset)
    //   Get("k") → MVCCGet sees meta.Timestamp = 1.1s
    //             1.0 < 1.1 ≤ 1.25 → uncertain
    //             returns UncertaintyError{ExistingTimestamp: 1.1s}
    return err
})
// Wrapper:
//   clock.Update(1.1s) → clock's state now has WallTime ≥ 1.1s
//   Abort; loop.
//
// Attempt 2:
//   Begin calls clock.Now() → returns something > 1.1s (say 1.100000001s)
//   ReadTimestamp = 1.100000001s
//   MaxTimestamp  = 1.35s
//   Get("k") → meta.Timestamp = 1.1s, readTS = 1.100000001s
//             readTS > 1.1s, so 1.1s is visible (not uncertain, it's in the past)
//             Seek lands on version 1.1s → returns "v"
```

The wrapper absorbs the uncertainty restart. To the caller, the transaction just took two attempts — the retry is invisible except as a latency bump.

---

## Why `clock.Update(unc.ExistingTimestamp)` works

Two guarantees:

1. **`clock.Update(remote)` advances the clock's internal state to `max(state, remote).Next()`** — so the next `Now()` returns a timestamp strictly greater than `remote`. (HLC's Update rule.)

2. **`Begin` calls `clock.Now()`** at the top to set `ReadTimestamp`. So after `Update`, the next `Begin`'s `ReadTimestamp > remote`.

Together: after `clock.Update(unc.ExistingTimestamp)`, the next attempt's `ReadTimestamp > unc.ExistingTimestamp`, so `meta.Timestamp ≤ ReadTimestamp` and the uncertain value is now visible as a normal committed version. Problem dissolved.

This is the same `Update` call M4 will use to absorb remote timestamps on every RPC. Our Step 9 reuse of the mechanism — feeding it the uncertain write's timestamp — makes the single-node uncertainty restart work on exactly the same code path.

---

## What about "certain nodes"?

CockroachDB's full implementation tracks which nodes have already triggered uncertainty restarts in the current transaction. Once we've restarted past a node's fastest possible write, further values from that node cannot be uncertain — we've already bumped past their maxOffset.

Without the bookkeeping, a transaction reading many keys could bounce through many uncertainty restarts, each pushing `ReadTimestamp` forward by the fastest write seen so far. Pathological but theoretically unbounded.

With the bookkeeping, each node can trigger at most one restart per transaction. The transaction converges after at most O(nodes) restarts.

**We didn't implement this.** On single node, there's exactly one "node" (ourselves), and we never actually hit uncertainty in normal operation, so the optimization is unnecessary. M4 will add `CertainNodes map[int32]struct{}` to the `Transaction` record and maintain it as uncertainty restarts happen. The hook is straightforward: at the start of `handleReadIntent`/`uncertainty`, check whether the blocker's node is already certain. If so, skip the restart.

Deferring this is the right M2 call: simpler now, clean M4 addition later.

---

## Design choices & alternatives

### 1. Uncertainty check inside MVCCGet vs. in the coordinator

- **Chosen**: The check runs inside `MVCCGet`, parameterized by `opts.MaxTimestamp`.
- **Alternative**: Coordinator calls `MVCCGet`, then does a separate "uncertainty peek" against metadata.

**Why in MVCCGet.** MVCCGet already reads the metadata and inspects `meta.Timestamp` — the uncertainty check is literally one `if` statement added to existing information. Moving the check to the coordinator would require a second call (either another `MVCCGet` or exposing metadata directly), doubling the engine traffic for every read.

Also, the check is *about* MVCC semantics — what does "version ≤ timestamp" actually mean? MVCC is the natural layer to answer that. The coordinator supplies the policy (via `MaxTimestamp`); MVCC enforces it.

### 2. `MaxTimestamp` on `ReadOptions` vs. a global context

- **Chosen**: Per-call option on `ReadOptions`.
- **Alternative**: A package-level or engine-level "current maxOffset" threaded through implicitly.

**Why per-call.** Different transactions may have different `MaxTimestamp` values (depends on when they started). Different non-transactional reads may not want the check at all. A global setting would couple MVCC to a notion of "the reader's context," which MVCC shouldn't need to know about. Per-call keeps MVCC stateless — you ask a question, it answers.

Zero `MaxTimestamp` means "no check" — a sentinel that naturally matches `hlc.Timestamp{}`'s zero value. Non-transactional reads don't need to know about uncertainty; they just don't supply the option.

### 3. Own-intent exclusion vs. no special case

- **Chosen**: Skip uncertainty check when `meta.Txn == opts.Txn`.
- **Alternative**: Let the check fire on our own intent and handle the resulting retry elsewhere.

**Why skip.** Our own intent in the window would make us restart ourselves. On restart, we'd write a new intent, which again sits in the window (or a similar one), and we restart again. Loop. The own-intent exclusion is a correctness requirement, not an optimization.

Alternative implementation: could filter at the runner level ("is this our own intent? if so, ignore the UncertaintyError"). But the check is cheaper where we already know the answer — MVCC has `opts.Txn` and `meta.Txn` right there.

### 4. `clock.Update(existingTimestamp)` vs. bumping ReadTimestamp directly

- **Chosen**: Call `clock.Update(unc.ExistingTimestamp)` in the wrapper; the retry's `Begin` takes a fresh timestamp.
- **Alternative A**: Set `tc.txn.ReadTimestamp = unc.ExistingTimestamp.Next()` directly and re-run the closure without starting a new transaction.
- **Alternative B**: Add `RunTransaction`-level state for "minimum ReadTimestamp for the next attempt."

**Why clock.Update.** It uses the existing HLC mechanism exactly as designed. HLC's whole point is to incorporate remote timestamps into the local clock's state so subsequent `Now()` calls respect the causality. An uncertain value from "the future" (from our perspective) is semantically identical to a remote timestamp we're being told about. Same tool, same API.

Alternative A would work but bypasses HLC — any other transaction starting on this node *after* ours would still use the un-updated clock and hit the same uncertainty. By advancing the shared clock, we preempt future restarts for *other* transactions too.

Alternative B would require passing ReadTimestamp hints through `Begin` — a new API. The clock is already shared state; reusing it is cheaper than adding a parallel mechanism.

### 5. Check `meta.Timestamp` only vs. scanning for uncertain versions

- **Chosen**: Use `meta.Timestamp` (the newest version or intent timestamp) as the uncertainty probe.
- **Alternative**: Iterate through versions and find any version within the window.

**Why meta-only.** `meta.Timestamp` is the newest version — if it's above `MaxTimestamp`, no uncertainty. If it's in the window, return uncertainty immediately. If it's below `ReadTimestamp`, all older versions are also below `ReadTimestamp` and can't be in the window.

Scanning would be strictly slower with no correctness benefit. The newest version's timestamp answers the question about any version's uncertainty, because windows are contiguous and versions come in descending timestamp order.

### 6. No `CertainNodes` bookkeeping in M2

- **Chosen**: Defer `CertainNodes` to M4.
- **Alternative**: Add the field and mechanic now.

**Why defer.** On single node there's one participant, no realistic way to trigger uncertainty more than once per test (the manual clock we control), no production workload to tune against. Adding the map and its invalidation logic would be speculative — no code path to exercise it. M4 has concrete multi-node scenarios and real NodeIDs; that's when the optimization becomes testable and tunable.

The existing code leaves a natural place for it: `UncertaintyError` carries the witnessed `ExistingTimestamp` but not a node ID. When M4 adds node identity, the error carries it and the wrapper populates a `CertainNodes` set on the transaction record.

### 7. `MaxTimestamp` computed as `ReadTimestamp + maxOffset` at Begin

- **Chosen**: `MaxTimestamp` is set once at `Begin` and doesn't change during the transaction.
- **Alternative**: Recompute on each read based on the current `ReadTimestamp`.

**Why fix at Begin.** `MaxTimestamp` represents "the latest possible timestamp anyone could have with a 'before us in real time' relationship." That's determined by the moment the transaction *started* — specifically, by the wall time at Begin. A transaction that has been running for a while doesn't expand its uncertainty window; the window reflects the clock skew at the transaction's starting moment.

Recomputing would make the window creep forward, eventually making the check useless — and it wouldn't be correct anyway: a value committed by another node *after* our Begin shouldn't be uncertain (we started before them in real time, so they're definitely "after us").

---

## What's left

Step 10 is the capstone: end-to-end integration tests exercising multiple transactions under real contention, plus the final engineering blog summarizing the whole M2 journey.

After Step 10, M2 is complete. The transaction layer is ready for M3 (RPC / gossip) and M4 (Raft + ranges), where all this machinery will scale out to distributed nodes.

---

## Takeaways

1. **The uncertainty window is a correctness fix for distributed clocks.** Without it, a value written by a slightly-fast remote node can look "in the future" when it's really "in the past in real time." The window marks that ambiguity.

2. **The check is dead code on a single node.** Zero clock skew means no value is ever uncertain. The machinery exists for M4's distributed use case.

3. **`clock.Update(existingTimestamp)` is the natural retry hook.** It's the same mechanism HLC uses to absorb remote timestamps — reused here for "I saw a timestamp I can't explain yet."

4. **Own-intent exclusion is a correctness requirement.** Without it, a transaction writing an intent in its own uncertainty window would restart itself forever.

5. **`CertainNodes` bookkeeping deferred to M4.** On single node there's no meaningful notion of a "certain" node. When real NodeIDs arrive, the optimization adds transparently.

6. **The check fits in one line in MVCCGet.** All the complexity is in understanding *why* the check is needed; the code itself is trivial — the payoff for designing the transaction record and the HLC correctly from the start.
