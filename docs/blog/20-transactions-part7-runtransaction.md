# Transactions, Part 7 — RunTransaction: The Retry Wrapper

Steps 1–7 built everything a transaction needs to *survive* conflicts: structured errors, priority arbitration, ghost-intent cleanup, push rules, isolation checks. But every one of those paths ended with "return a `TxnRetryError` to the caller." For seven steps, "the caller" was hypothetical. Step 8 makes the caller real — or rather, makes most callers disappear. `RunTransaction` takes a closure and a retry budget, runs the transaction, and handles restarts transparently. The call site goes from a 30-line retry loop to a single function call.

---

## The problem

Without `RunTransaction`, a correct user-level transaction looks like:

```go
for attempt := 0; attempt < 50; attempt++ {
    tc, err := txn.Begin(engine, clock, cache, txn.SSI)
    if err != nil { return err }

    balance, err := tc.Get([]byte("account:42"))
    if err != nil {
        if isRetry(err) { tc.Abort(); continue }
        tc.Abort()
        return err
    }

    newBalance := adjust(balance)
    if err := tc.Put([]byte("account:42"), newBalance); err != nil {
        if isRetry(err) { tc.Abort(); continue }
        tc.Abort()
        return err
    }

    if err := tc.Commit(); err != nil {
        if isRetry(err) { continue }
        return err
    }
    return nil
}
return errors.New("too many retries")
```

That's a lot of boilerplate to say "move $X between accounts." Every single call site duplicates:
- The retry loop
- `errors.As` or `errors.Is` checks for `TxnRetryError`
- Abort-on-failure
- Priority handling
- Retry budget bookkeeping

The wrapper collapses all of that into a closure:

```go
err := txn.RunTransaction(engine, clock, opts, func(tc *txn.TxnCoordSender) error {
    balance, err := tc.Get([]byte("account:42"))
    if err != nil { return err }
    return tc.Put([]byte("account:42"), adjust(balance))
})
```

The closure describes the transaction's logical work, not the retry machinery. Every retry just runs the closure again with a fresh coordinator.

---

## What the wrapper actually does

Five concerns on every iteration:

1. **Fresh coordinator** — `Begin` allocates a new TxnID, timestamp, priority.
2. **Priority floor** — if a prior attempt accumulated a `SuggestedMinPri`, bump the new coordinator to at least that value.
3. **Run the closure** — if it returns `TxnRetryError`, capture the new priority suggestion, abort, loop. Otherwise:
4. **Commit** — if Commit returns `TxnRetryError`, same loop. Otherwise return the commit result.
5. **Non-retry errors** (from closure or Commit) — Abort the transaction (for cleanup), return the error to the caller. No retry.

Explicit pseudo-code:

```go
for attempt := 0; attempt < maxRetries; attempt++ {
    tc := Begin(...)
    applyPriorityFloor(tc, priorityFloor)

    err := fn(tc)

    if retry := asRetry(err); retry != nil {
        priorityFloor = bump(tc.priority, retry.SuggestedMinPri)
        tc.Abort()
        continue
    }
    if err != nil {
        tc.Abort()
        return err  // permanent
    }

    commitErr := tc.Commit()
    if commitErr == nil { return nil }
    if retry := asRetry(commitErr); retry != nil {
        priorityFloor = bump(tc.priority, retry.SuggestedMinPri)
        tc.Abort()
        continue
    }
    tc.Abort()
    return commitErr  // permanent
}
return ErrTooManyRetries
```

---

## Three kinds of closure return values

The closure's return value determines the wrapper's action:

| Return | Wrapper behavior |
|---|---|
| `nil` | Call Commit. If it succeeds, return nil. If it returns retry, loop. |
| `*TxnRetryError` (or wraps one) | Abort, bump priority, loop. |
| Any other error | Abort (intents cleaned up), return the error. |

The last case is the critical one for usability. Your business logic can freely return its own errors — "insufficient funds," "user not found," "validation failed" — and the wrapper won't retry. A retry loop that doesn't know the difference between "conflict" and "application-level rejection" would retry forever on a persistent business-logic failure.

The distinction is encoded in the error type, not the error message. `TxnRetryError` is a structured type; anything else is a permanent error. No magic strings to match.

---

## Priority floor: making retries monotonic

When a conflict sends us to retry, the blocker's record (via `TxnRetryError.SuggestedMinPri`) tells us the minimum priority we'd need to win next time. We take that hint and also guarantee our own priority increases:

```go
func bumpPriorityFloor(current, suggested int32) int32 {
    bump := current + 1
    if suggested > bump {
        return suggested
    }
    return bump
}
```

Two guarantees:
- **At least `+1`** — we never retry at the same priority.
- **At least the suggestion** — if we lost to someone at priority 1000, we come back at priority ≥ 1001 next time.

Why both? Consider:
- Without `+1` → if the suggestion is ever smaller than our current priority (unusual but possible during ghost-cleanup retries where no priority fight happened), we'd retry at the same priority. A tie in the next fight means we lose again.
- Without the suggestion → if the blocker was at priority 1000 and our current priority was 10, incrementing to 11 leaves us still losing to that blocker. Wasted retries.

Both guarantees together give us **monotonic progress**: every retry moves us strictly closer to being the high-priority side.

### Why apply the floor via `applyPriorityFloor` not via `Begin`

`Begin` allocates a fresh random priority. We can't pass "minimum priority" into `Begin` directly without changing its signature. Instead, the wrapper calls `Begin` as usual (random priority), then immediately bumps if needed:

```go
tc, err := Begin(engine, clock, cache, isolation)
if nextPriorityFloor > 0 {
    applyPriorityFloor(tc, nextPriorityFloor)
}
```

`applyPriorityFloor` persists the bumped record so that any other coordinator encountering our intents sees the right priority on first read. Failing to persist would mean our next priority fight uses a stale value from the record.

---

## Why a new TxnID on every retry

We allocate a fresh `TxnID` through `Begin` on each attempt rather than reusing the old one. This is a deliberate simplification.

### The CockroachDB approach: epochs

Production CockroachDB distinguishes two restart flavors:

- **Transaction restart** (same logical txn, new "epoch") — the coordinator is still alive and owns the identity; it resets timestamps/priority and re-runs. Intents from the old epoch are tagged with the old epoch number; the coordinator recognizes them as its own and overwrites rather than conflicts.
- **Transaction abort** (fully dead) — another txn won a priority fight and flipped the record to ABORTED. The old TxnID is dead forever; any retry must allocate a new ID.

The epoch machinery is significant engineering: new field on the record, intent tagging, epoch-aware conflict resolution in MVCC. It pays for itself in high-contention workloads where a single logical txn may retry dozens of times and rewriting all its intents each time becomes expensive.

### Our choice: new TxnID every time

For DucklingDB we unify both cases: **every restart gets a new TxnID.** Pros:
- No epoch field to thread through the record.
- No epoch-aware intent tagging in MVCC.
- Mental model is simpler: an aborted TxnID stays aborted forever; a restart is "a new transaction that happens to replay the same logic."

Cons:
- Intents from the doomed attempt stick around briefly. They get cleaned up via Step 4's foreign-intent resolution (any subsequent transaction hitting those intents finds the old TxnID's record marked ABORTED and cleans up).
- Slightly more write traffic — each retry re-writes all its intents.

For an educational single-node project, the simplicity is worth the overhead. The retry loop is still correct under this model; it's just less optimal.

---

## Abort on every exit path

`RunTransaction` calls `Abort` in three places:

1. On retry — so our intents don't leak while we loop.
2. On permanent closure error — so our intents don't leak when business logic rejects.
3. On permanent commit error — same reason.

`_ = tc.Abort()` is deliberate: Abort may return `ErrTxnFinalized` if `Commit`'s `refreshRecord` already moved the coordinator to ABORTED (external abort). We ignore that error because the cleanup was already done.

The symmetry matters: *every* code path that leaves the wrapper (except the success case) goes through `Abort`. Result: no coordinator ever leaks intents. If the wrapper's caller gets an error, the transaction's effects are gone.

---

## Walkthrough: the classic transfer

Let's trace a bank transfer through the full wrapper + coordinator stack.

```go
err := txn.RunTransaction(engine, clock, opts, func(tc *txn.TxnCoordSender) error {
    a, _ := tc.Get([]byte("alice"))
    b, _ := tc.Get([]byte("bob"))

    aBal := decode(a)
    if aBal < 50 {
        return errors.New("insufficient funds")
    }

    tc.Put([]byte("alice"), encode(aBal - 50))
    tc.Put([]byte("bob"), encode(decode(b) + 50))
    return nil
})
```

**Attempt 1:** Begin allocates `TxnID = abc...`, priority 42.

```
Get(alice)    → reads "$100", registers in tscache
Get(bob)      → reads "$20",  registers in tscache
Put(alice, $50)   → intent, tracked in IntentKeys
Put(bob, $70)     → intent, tracked in IntentKeys
fn returns nil.

Commit:
  refreshRecord() — pick up any external changes. None. Status still PENDING.
  checkCommitIsolation() — SSI: writeTs == readTs. OK.
  flip record COMMITTED. persist.
  resolveIntents: finalize alice and bob as committed.
Return nil.
```

RunTransaction returns nil. Transfer done.

**Now the conflict case.** Suppose a concurrent transaction also adjusts alice. That transaction commits first, at a timestamp after ours started. On our `Put(alice)`:

```
Put(alice, $50):
  MVCCPut → WriteTooOldError{Existing: t_their_commit}
  writeLocked: bump WriteTimestamp past t_their_commit
  retry MVCCPut → succeeds
  WriteTimestamp is now > ReadTimestamp
```

Our fn returns nil. We proceed to Commit:

```
Commit:
  refreshRecord() → Status still PENDING (nobody aborted us)
  checkCommitIsolation() — SSI: ReadTs < WriteTs → TxnRetryError!
  Abort called (cleanup our intents on alice and bob)
  Return *TxnRetryError
```

RunTransaction catches the retry error:

```
bump priority from 42 to max(Suggested, 43) = 43
nextPriorityFloor = 43
loop
```

**Attempt 2:** Begin allocates a new TxnID, new priority (random), then `applyPriorityFloor(43)`. Our fresh read snapshot is taken *after* the concurrent transaction's commit, so `Get(alice)` now sees alice's new balance. We re-compute based on the *current* state. No `WriteTooOldError` this time — our WriteTimestamp is above the other txn's commit naturally. Commit succeeds.

The retry was invisible to the caller. The callback ran twice; the second attempt saw updated data. That's exactly the semantics a user wants: "do this thing; if the world changed under you, redo it against the new world."

---

## A subtle correctness note: idempotence

Because the closure re-runs on every retry, **the closure must be idempotent or at least tolerant of re-execution**. Side effects outside the coordinator (logging, HTTP calls, incrementing counters) happen once per attempt, not once per logical transaction.

This isn't a DucklingDB-specific limitation; every SSI/SI retry-based database has the same property. The standard guidance is: do all non-transactional side effects *after* `RunTransaction` returns successfully, not inside the closure. Inside the closure, confine yourself to `tc.Get`, `tc.Put`, `tc.Delete`, and pure computation on their results.

If you must do a side effect inside the closure — say, a log entry — make it idempotent (check if it's already logged, use a deduplication key, etc.).

---

## Design choices & alternatives

### 1. Closure-based API vs. explicit retry loop

- **Chosen**: `RunTransaction(engine, clock, opts, fn)` takes a closure.
- **Alternative A**: Expose `Begin` / conflict detection / retry helpers; caller writes the loop.
- **Alternative B**: Stateful API: `Txn.Begin()`, `.Retry()`, etc.

**Why closure.** It's the idiomatic Go pattern for "do work within a scoped context" (same as `http.HandlerFunc`, `filepath.Walk`, `sync.Once.Do`). The closure signature enforces the rules: the coordinator is accessible only inside the function, so callers can't accidentally use a stale coordinator across retries. The retry machinery is invisible, which is the whole point.

Alternative A forces every caller to duplicate the retry loop — every call site is a potential bug. Alternative B (stateful) makes it easy to call `.Begin` multiple times on the same `Txn` object, which muddles the semantics.

### 2. New TxnID on every retry vs. epoch-based restart

- **Chosen**: Fresh TxnID on each retry.
- **Alternative**: Keep the TxnID, bump an epoch field, recognize old-epoch intents as self-owned.

**Why fresh TxnID.** Simplicity. Epochs require a new `Epoch int32` field on the `Transaction` record, epoch-aware intent resolution in MVCC (an intent from the old epoch of the same TxnID is *ours* and can be overwritten without a conflict), and careful reasoning about when to bump the epoch vs. when to allocate a new TxnID. That's real engineering — worth it in production but too much for M2.

The cost of fresh TxnID is tiny: extra write traffic on the retry (re-writing intents) and lazy cleanup of the doomed attempt's orphan intents via the existing foreign-intent resolution path. Both are proportional to actual contention, not to logical transaction volume.

### 3. Bump priority by at least `+1` vs. trust the suggestion

- **Chosen**: `newPriority = max(SuggestedMinPri, oldPriority + 1)`.
- **Alternative**: `newPriority = SuggestedMinPri` only.

**Why at-least-+1.** Guarantees monotonic priority advance even when the suggestion is absent or smaller. Consider a commit-time SSI retry — `SuggestedMinPri` is `tc.txn.Priority` (from the retry-error construction). If we trusted the suggestion verbatim, we'd retry at the *same* priority, and the same commit push would trigger the same retry, and we'd loop until the budget exhausts.

With `+1`, we strictly advance. Combined with `SuggestedMinPri` when it exceeds `+1`, we jump straight past known blockers when possible. Best of both.

### 4. Abort on retry (best-effort) vs. never abort mid-retry

- **Chosen**: Call `Abort` before looping, ignore the error.
- **Alternative**: Skip Abort on retry; rely on lazy cleanup.

**Why explicit Abort.** Leaving intents behind would multiply cleanup cost: every intent from a doomed attempt becomes a foreign-intent-resolution candidate for every subsequent transaction that touches those keys. Aborting proactively cleans up *our own* intents, which is cheap (we know exactly which keys we wrote — `IntentKeys` list).

Lazy cleanup still runs as a backstop: if our Abort itself fails partway (engine write error), the half-cleaned intents stay and get resolved on demand. So Abort is an optimization, not a correctness requirement.

### 5. Fixed retry budget vs. exponential backoff

- **Chosen**: Fixed 50-attempt budget, no backoff between attempts.
- **Alternative**: Exponential backoff with jitter between retries.

**Why no backoff.** Under contention, backoff is a throughput killer for all but the winner. On a single-node educational system, there's no network round trip to amortize — a retry is microseconds of CPU. Real production systems add jitter/backoff to avoid thundering herds against a hot key, but for our scope and scale, the loop is cheap enough that back-to-back retries are fine.

The priority bump *is* a form of backoff: low-priority retriers lose faster, which reduces their contention contribution. Without backoff, the losing txn cycles through retries until its priority wins; the workload converges naturally.

Production systems adding backoff/jitter on top of priority bumping is a "belt and suspenders" approach that matters under heavy concurrency. Our tests don't need it.

### 6. Options struct vs. individual parameters

- **Chosen**: `RunOptions{Isolation, Cache, MaxRetries}` struct.
- **Alternative A**: Individual positional parameters: `RunTransaction(engine, clock, iso, cache, maxRetries, fn)`.
- **Alternative B**: Functional options: `RunTransaction(engine, clock, fn, WithIsolation(SSI), WithCache(c))`.

**Why struct.** Positional parameters get ugly fast (six args is too many; easy to swap). Functional options are powerful but heavy machinery for three optional fields. An options struct is the standard Go idiom for "a few optional knobs with sensible defaults" — familiar, trivially extensible (add a field, don't break the signature), and the zero value is valid (SSI, no cache, default retries).

### 7. Wrapper does not re-issue the user's operations via replay

- **Chosen**: The user's closure runs verbatim on each attempt. Any side-effecting calls inside it run each time.
- **Alternative**: Record the operations (Get/Put calls) in a log and replay only those on retry, skipping user code.

**Why closure-replay.** Operation replay would require capturing the arguments of every Get/Put call and reconstructing the operation on retry. That's a lot of buffering. More importantly, many transactions *compute* their writes based on earlier reads — a recorded-operation replay would need re-execution of the compute part anyway, collapsing back to closure-replay in all but trivial cases.

Closure-replay is simpler and matches real databases' semantics (CockroachDB's `crdb.ExecuteTx` does exactly this). The cost — user must make their closures idempotent — is the universal tax of optimistic-concurrency systems.

---

## What's next

Step 9 (uncertainty window) adds handling for the distributed-clock scenario: a read at `t=100` sees a committed write at `t=120`, and because the clock skew is ±25ms, that write *might* have happened before our read started. We can't tell, so we restart. This is a stretch goal on a single node — clock skew is zero, and the check never fires. But laying down the `UncertaintyError` type and the restart path here makes M4 (distributed) a plug-in.

Step 10 is the integration tests: two concurrent transactions under real contention, 100 concurrent random transactions for stress, and the capstone engineering blog.

---

## Takeaways

1. **The wrapper replaces a 30-line retry loop with a closure call.** `RunTransaction(engine, clock, opts, fn)` is all the user writes.

2. **Three return-value categories from the closure**: `nil` → commit; `TxnRetryError` → retry; any other error → abort and return. The type distinction keeps business-logic errors from triggering retries.

3. **Priority advances monotonically on retry.** `max(SuggestedMinPri, current+1)` guarantees progress — every retry is strictly closer to winning.

4. **Every exit path goes through Abort.** Success commits; failures abort. No code path leaves intents behind (except brief lazy cleanup from external aborts).

5. **Fresh TxnID on every retry is the simple choice.** Epochs would be more efficient but add machinery; for M2 scope the fresh-ID approach is correct and half the code.

6. **The closure must be idempotent or close to it.** Side effects outside the coordinator run once per attempt, not once per logical transaction. This is a universal tradeoff of optimistic concurrency.
