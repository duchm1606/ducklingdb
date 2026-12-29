# Transactions, Part 4 — Read-Write Conflicts and the Timestamp Push

Step 4 handled two transactions both wanting to write the same key: one loses via a priority fight. Step 5 handles the subtler case where a *read* and a *write* disagree about time — and the elegant resolution: neither side blocks, neither dies, someone's timestamp just slides forward.

---

## Why push is the whole game

Traditional lock-based databases block. If transaction B wants to write a row that transaction A hasn't released, B waits until A commits. The waiting graph gets cycles, you add deadlock detection, you add fairness heuristics — it's a lot of machinery.

MVCC opens a different door: every write is at a *timestamp*. If we can change the timestamp of a write without changing its semantics, we can resolve many conflicts by just moving timestamps around. No waiting, no locks, no cycles.

That's the push rule. Every conflict in Step 5 collapses to the same mechanic: **if something is at the wrong time, move it.**

Three scenarios need pushing:

1. **Writer vs. timestamp cache** — some reader already read this key at a timestamp ≥ our write timestamp. Pushing our write past the reader is necessary to keep the reader's snapshot consistent.

2. **Writer vs. newer committed value** — a committed version already sits at a timestamp ≥ ours. We can't slip a write below it (it would look like the newest version to some readers and the older version to others, depending on read timestamp). Push ours above the existing one.

3. **Reader vs. older intent** — we're reading at some timestamp T and there's an uncommitted intent at T' ≤ T. Rather than block, push the *writer's* commit timestamp above our T. Now the intent is "in the future" relative to us, and we just read the committed version below.

All three reduce to `current = max(current, floor) + 1` — the timestamps involved differ, but the mechanic is identical.

---

## Why push is *better* than block

Push and block have different failure modes:

| Concern | Block | Push |
|---|---|---|
| Latency | Readers wait for writers | No waiting |
| Liveness | Needs deadlock detection | No cycles possible |
| Throughput | Serializes conflicting txns | Parallel progress |
| Correctness | Relies on lock ordering | Timestamps directly encode order |
| Complexity | Lock manager, waiters, timeouts | Timestamp comparison |

The push model also meshes with HLC: once we've agreed that time is a first-class value we stamp on everything, moving that value around becomes a natural operation. Locking would require a parallel universe of metadata (lock tables, lock queues) on top of the timestamps we already have.

The one thing push *does* require: we have to accept that a transaction's commit timestamp might not be the timestamp it started with. That's the isolation-level question (Steps 6 and 7): if a push moves our `WriteTimestamp` past our `ReadTimestamp`, can we still commit? SI says yes, SSI says "only if you restart." Step 5 just makes the push happen; the consequence of the push is decided later.

---

## Three scenarios, three push sources

### Scenario 1: writer pushed past the timestamp cache

Blog 15 introduced the anomaly: a writer committing below a completed reader's timestamp retroactively invalidates that read. The fix is to consult the timestamp cache before every write.

```
T=10:  Txn A  Get(x)        [cache.Add(x, 10)]   → "v0"
T=5:   Txn B  Put(x, "v1")  [cache.GetMax(x) → 10]
              WriteTimestamp pushed to 11
              MVCCPut(x, 11, "v1")
```

Implementation is a single line at the top of `writeLocked`:

```go
tc.pushPastCachedRead(key)
```

which does:

```go
cached := tc.tscache.GetMax(key)
if tc.txn.WriteTimestamp.LessEq(cached) {
    tc.txn.WriteTimestamp = cached.Next()
}
```

And `Get` registers reads:

```go
if tc.tscache != nil {
    tc.tscache.Add(key, tc.txn.ReadTimestamp)
}
```

That's it for scenario 1.

### Scenario 2: writer pushed past a newer committed version

This is new to Step 5. When MVCC sees a write at `ts_w ≤ existing_committed_ts`, it now returns a `WriteTooOldError`:

```go
type WriteTooOldError struct {
    Key                []byte
    RequestedTimestamp hlc.Timestamp
    ExistingTimestamp  hlc.Timestamp
}
```

The error carries the existing committed timestamp so the coordinator knows exactly where to push to. In `writeLocked`:

```go
if too := extractWriteTooOld(err); too != nil {
    tc.bumpWriteTimestampTo(too.ExistingTimestamp.Next())
    continue   // retry the write
}
```

Why is this its own error and not just a silent push inside MVCC? Two reasons:

1. **MVCC is a layer below transactions.** It reports conditions; it doesn't decide transaction-level policy. Deciding to push is the coordinator's job because the coordinator knows the transaction's `WriteTimestamp` and owns all the other push rules.

2. **Making it explicit lets the caller decide.** A non-transactional write (txn == nil) might want to fail rather than silently have its timestamp reassigned. The error surfaces the condition; each caller chooses how to react.

### Scenario 3: reader pushes a pending blocker

This is the most novel part. Before Step 5, a read that hit a foreign intent just returned an error. With the push rule in place, we can do better: **change the intent's timestamp**.

The mechanics:

1. Reader encounters intent at `intent_ts = 10`, reader is at `read_ts = 20`.
2. Reader loads the blocker's transaction record. It's PENDING.
3. Reader updates the blocker's `WriteTimestamp` to `read_ts + 1 = 21` and persists the record.
4. Reader calls `MVCCPushIntent` to rewrite the physical intent at `ts = 21`.
5. Reader retries its `MVCCGet`. The intent is now at `ts = 21 > 20`, so MVCC's intent-visibility check (`intent_ts ≤ read_ts`) fails, and the reader falls through to read the prior committed version.

The reader sees the old committed version. The blocker's coordinator is blissfully unaware that its commit timestamp has moved. When the blocker eventually commits, it'll commit at the pushed timestamp. (SSI then forces it to restart; SI lets it commit — that's Step 7.)

The key invariant: **nobody waits.** The reader's read returns. The blocker keeps running. The push is a pure data manipulation that unblocks the reader without affecting the blocker's forward progress.

---

## MVCCPushIntent in detail

The new MVCC primitive that makes scenario 3 work:

```go
func MVCCPushIntent(engine storage.Engine, key []byte, txnID TxnID,
                    newTimestamp hlc.Timestamp) error
```

It behaves as a no-op in several cases:
- No metadata for the key → nothing to push.
- Metadata has no intent → nothing to push.
- Intent belongs to a different txn → not our business (race with another resolver).
- `newTimestamp ≤ current intent_ts` → push must strictly advance (monotonicity).

Otherwise it:
1. Reads the existing intent entry at `encoded(key, old_ts)`.
2. Writes the same bytes (including the MVCC value tag — preserves live-vs-tombstone) at `encoded(key, new_ts)`.
3. Deletes the old entry.
4. Updates metadata to point at the new timestamp.

Crash-safety note: if we crash between steps 2 and 3, there are temporarily two entries for the same intent. Since MVCC's descending-timestamp seek finds the newer one first, reads still return the right result during the window. Step 3's delete or any subsequent resolve eventually cleans up the stale entry. **This is the same "newer-wins" invariant the LSM engine already relies on** — MVCC reads walk versions newest-to-oldest and stop at the first visible one.

The function *does not* commit the intent. It's still pending, still owned by the same txn. Only the timestamp moved.

---

## Putting it all together: the new `writeLocked`

Here's the full flow with all three Step 4/5 rules:

```go
func (tc *TxnCoordSender) writeLocked(key, value []byte, isDelete bool) error {
    // Rule 1 (Step 5): push past cached reads.
    tc.pushPastCachedRead(key)

    for range maxWriteIntentResolutions {
        err := /* MVCCPut or MVCCDelete */

        if err == nil { break }

        // Rule 3 (Step 5): WriteTooOldError → bump past existing version.
        if too := extractWriteTooOld(err); too != nil {
            tc.bumpWriteTimestampTo(too.ExistingTimestamp.Next())
            continue
        }

        // Rule 2 (Step 4): WriteIntentError → priority fight / ghost cleanup.
        intentErr := extractWriteIntent(err)
        if intentErr == nil { return err }
        retry, resolveErr := tc.resolveForeignIntent(intentErr)
        if resolveErr != nil { return resolveErr }
        if !retry { return fmt.Errorf("unreachable") }
    }

    tc.txn.AddIntentKey(key)
    return tc.writeTxnRecord()
}
```

And `Get`:

```go
func (tc *TxnCoordSender) Get(key []byte) ([]byte, error) {
    for range maxWriteIntentResolutions {
        val, err := mvcc.MVCCGet(tc.engine, key, tc.txn.ReadTimestamp, ...)
        if err == nil {
            if tc.tscache != nil {
                tc.tscache.Add(key, tc.txn.ReadTimestamp)
            }
            return val, nil
        }

        intentErr := extractWriteIntent(err)
        if intentErr == nil { return nil, err }

        retry, resolveErr := tc.handleReadIntent(intentErr)
        if resolveErr != nil { return nil, resolveErr }
        if !retry { return nil, fmt.Errorf("unreachable") }
    }
    return nil, fmt.Errorf("exceeded attempts")
}
```

The retry loop mirrors `writeLocked` — each iteration either succeeds or has a concrete resolver that moves the problem out of the way.

---

## Walkthrough: reader pushes a writer, then reader registers its own read

Two transactions, interleaved:

**Setup.** Key X has a committed value "old" at t=500.

**Writer starts.**

```
Writer.Begin() at t=700, priority=10
Writer.Put(X, "new")
  → MVCCPut(X, t=700, "new", WriterID) → intent at t=700
  → metadata(X) = {timestamp: 700, txn: WriterID, txnTimestamp: 700}
  (Writer's coordinator is now idle, hasn't committed yet)
```

**Reader starts much later.**

```
Reader.Begin() at t=2000
Reader.Get(X)
  → MVCCGet(X, t=2000, ReadOptions{Txn: ReaderID})
    → metadata.HasIntent() ✓
    → intentVisible = 700 ≤ 2000 ✓
    → ownIntent = false
    → returns WriteIntentError{TxnID: WriterID, Timestamp: 700}

  → handleReadIntent
    → LoadTxnRecord(WriterID) → {status: PENDING, WriteTimestamp: 700, Priority: 10}
    → blocker.Status == PENDING
    → push_to = reader.ReadTimestamp.Next() = t=2001

    → blocker.WriteTimestamp (700) < push_to (2001) → update
    → blocker.WriteTimestamp = 2001
    → persist blocker record

    → MVCCPushIntent(X, WriterID, 2001)
      → reads intent entry at encoded(X, 700) = "live: new"
      → writes entry at encoded(X, 2001) = "live: new"
      → deletes encoded(X, 700)
      → metadata(X) = {timestamp: 2001, txn: WriterID, txnTimestamp: 2001}

  → retry MVCCGet(X, t=2000, ...)
    → metadata.HasIntent() ✓
    → intentVisible = 2001 ≤ 2000 ✗   ← the push did its job
    → fall through to seek
    → Seek finds the committed version at t=500
    → returns "old"

  → Reader gets "old" and the read is registered: tscache.Add(X, 2000)
```

**Later, the writer commits.**

```
Writer.Commit()
  → Writer still has tc.txn.WriteTimestamp = 700 (stale!)
  → Writer.Status = TxnCommitted
  → writeTxnRecord()
     ← But the record on disk says WriteTimestamp = 2001 (the push)!
     ← writeTxnRecord overwrites with local state = {status: COMMITTED, WriteTimestamp: 700}
```

Hmm, that last step is a bug in our current code — Writer's in-memory state doesn't match the persisted record after the push. When Writer calls Commit, it clobbers the pushed timestamp with its stale 700.

**This is a real issue Step 8 fixes.** The `RunTransaction` wrapper will re-read the record before committing, pick up any pushes that happened, and convert "pushed past ReadTimestamp" into a restart (SSI) or a commit at the pushed timestamp (SI). Step 5 lays the mechanism; Step 7 wires it into isolation-level decisions; Step 8 makes the coordinator aware that its own record may have drifted.

For now: the reader correctly returns "old," the blocker's record carries the pushed timestamp, and the write of the blocker's local state on commit is logically wrong but tested only in isolation.

---

## Design choices & alternatives

### 1. Push the blocker vs. block the reader

- **Chosen**: Reader pushes blocker's `WriteTimestamp` past reader's `ReadTimestamp`.
- **Alternative**: Reader blocks on a wait-queue until the blocker commits or aborts.

**Why push.** MVCC + HLC gives us first-class timestamps — moving them is a primitive operation. Locking would require bolting on a separate lock-manager / wait-queue / deadlock-detector subsystem. Push gets liveness for free: no cycles, no fairness heuristics. The only price is accepting that a transaction's commit timestamp may differ from its start timestamp, which SI/SSI handle explicitly.

Blocking also has worse tail latency — a long-running blocker stalls every reader of that key until it finishes. Pushing lets readers make progress at the cost of possibly forcing the blocker to restart (under SSI). In most workloads there are far more readers than long-running writers, so this tradeoff favors push.

### 2. Push intent physically vs. only push the record

- **Chosen**: `MVCCPushIntent` rewrites the intent entry at the new timestamp AND updates the blocker's record `WriteTimestamp`.
- **Alternative**: Only update the record; compute effective intent timestamp as `max(intent_physical_ts, record.WriteTimestamp)` at every read.

**Why push physically.** The alternative requires every `MVCCGet` to load the blocker's record to compute the effective timestamp — that's a second engine read per intent encountered. Rewriting the intent physically means MVCC's existing visibility check (`intent_ts ≤ read_ts`) keeps working without modification. The cost is one-time at push (three engine writes: new entry, delete old entry, update metadata); the benefit is amortized across every subsequent read.

Cockroach's production implementation is actually closer to the alternative for efficiency (they track an "effective timestamp" separately to avoid the rewrite). For an educational single-node system, physical push is much easier to reason about and test.

### 3. `WriteTooOldError` with structured payload vs. silent push inside MVCC

- **Chosen**: Return `WriteTooOldError` from MVCCPut/Delete; coordinator reads the payload and decides.
- **Alternative A**: MVCC silently pushes the write to `existing_ts.Next()` and returns success with the new timestamp in a return value.
- **Alternative B**: MVCC refuses and returns a sentinel; the coordinator has to query metadata separately to figure out the push target.

**Why structured error.** Alternative A changes the MVCC API shape (need to return a timestamp) and hides policy inside a lower layer. Alternative B forces an extra read. The structured error threads the information through the existing error channel: the coordinator extracts `ExistingTimestamp` via `errors.As` and pushes accordingly. No API churn, no extra I/O.

It also keeps MVCC neutral about transaction policy. A non-transactional caller (txn = nil) gets the same error and can decide: some non-transactional flows (e.g., a bulk load) might want to fail rather than silently reassign timestamps.

### 4. Per-coordinator timestamp cache integration vs. global

- **Chosen**: The cache is a shared `*tscache.Cache` passed to `Begin`. All coordinators on a node share it.
- **Alternative**: Each coordinator has its own cache.

**Why shared.** The point of the cache is to *communicate between transactions*: "A read this at T=20, B, you're about to write at T=10, push." If each transaction had its own cache, there'd be no communication. The cache is node-scoped state that outlives any individual transaction.

For a distributed system (future M4), each range leaseholder has its own cache, sized per-range. We're single-node so one cache suffices.

### 5. `Begin` takes `*tscache.Cache` parameter (nullable) vs. mandatory

- **Chosen**: `Begin(engine, clock, cache, iso)` with `cache` nullable. Passing nil disables cache integration.
- **Alternative A**: Cache is mandatory; tests must construct one.
- **Alternative B**: Use an `Options` struct.

**Why nullable.** Many tests exercise specific code paths (priority fights, ghost cleanup) that don't care about the cache. Making it optional keeps those tests one line shorter and lets new test authors ignore an unfamiliar field. An options struct would be cleaner but requires a more invasive API change and a pattern we don't use elsewhere (`Begin(engine, ...)` is the simple form).

The `nil`-is-disabled pattern is idiomatic Go — same as passing `nil` for `context.Context` was historically, or passing `nil` for optional logger dependencies.

### 6. Bounded retry loop on `Get` vs. unbounded

- **Chosen**: `Get` uses the same `maxWriteIntentResolutions = 8` bound as `Put`.
- **Alternative**: Unbounded loop until success.

**Why bounded.** Same reasoning as Step 4. A healthy system resolves read intents in 1–2 iterations — push once, retry, succeed. If we're at iteration 8 still hitting an intent, something is pathologically wrong (race between pusher and another writer rewriting the intent under us, or a bug). Bounded errors are debuggable; infinite loops are nightmare.

### 7. Register read in cache *after* MVCC success, not before

- **Chosen**: `tscache.Add` is called only if the MVCCGet succeeded.
- **Alternative**: Add on every read attempt, success or failure.

**Why after-success.** If the read failed (WriteIntentError), the caller hasn't "observed" the snapshot yet — they're going to retry. Registering a failed attempt would pollute the cache with reads that don't logically correspond to any consumer's snapshot. Registering only completed reads means the cache reflects actual observations that need protection from future writers.

It also avoids a cascade: if the failed read triggered a push that changes what the retry sees, we'd register two different `readTS` values for sequential "attempts" of the same logical read. Cleaner to register once, at the end.

### 8. Lazy intent push vs. eager push at Begin

- **Chosen**: Push only when a reader encounters an intent.
- **Alternative**: Sweep the engine at Begin, pushing everything below the new read timestamp.

**Why lazy.** Sweeping at Begin is O(intents on node) per `Begin` call — linear cost for every transaction start, regardless of whether the reader ever touches those keys. Lazy push pays only when an actual conflict is observed. The downside is that the same intent might be pushed multiple times (by successive readers at higher timestamps), each time paying the same write cost — but that cost is tiny compared to scanning the whole engine, and it's proportional to contention rather than total data size.

---

## What's next

Step 5 wired in the push machinery. Steps 6 and 7 decide what happens *after* a push:

- **Step 6 (SI)**: A pushed `WriteTimestamp` is acceptable. Commit at the pushed timestamp.
- **Step 7 (SSI)**: A pushed `WriteTimestamp > ReadTimestamp` is not acceptable. Restart.

The pushing itself doesn't change — it's the same three rules. But the commit path learns to inspect `WriteTimestamp` vs `ReadTimestamp` and either commit or return a retry error.

Step 8 then fixes the coordinator-state-drift issue surfaced in the walkthrough: the coordinator re-reads its record before committing to pick up any pushes other transactions may have applied.

---

## Takeaways

1. **All three push scenarios are the same mechanic.** `current = max(current, floor).Next()`. The push sources differ (cache, existing version, reader), but the code is identical.

2. **Push beats block on liveness.** No cycles, no waiters, no deadlock detection. Timestamps carry the ordering information locks would otherwise need.

3. **Physical intent push is a primitive.** `MVCCPushIntent` moves the intent without committing it. After the push, MVCC's existing visibility check handles the "now in the future" semantics for free.

4. **`WriteTooOldError` keeps MVCC neutral.** The coordinator owns transaction policy; MVCC just reports conditions. The structured error threads the needed information through the existing error channel without extra I/O.

5. **Register reads after success, not before.** The cache reflects completed observations, not attempts. This is a subtle but important correctness point.

6. **The coordinator's in-memory state can drift from its record.** Once other transactions can push our record, our local copy is no longer authoritative. Step 8 handles this — commit paths re-read the record.
