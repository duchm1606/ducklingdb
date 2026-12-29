# Transactions, Part 2 — The Timestamp Cache

How DucklingDB's timestamp cache prevents a subtle read-write anomaly where a new commit could retroactively invalidate a past reader's snapshot. This post covers Step 3 of the M2 roadmap.

---

## The anomaly we're preventing

Imagine two concurrent transactions. A reads first; B writes later:

```
T=10:  Txn A  Get(account:42)  → "$100"   [read snapshot at T=10]
T=12:  Txn A  Commit
T=5:   Txn B  Put(account:42, "$50")  ← write timestamp earlier than A's read
T=15:  Txn B  Commit
```

A committed at T=12 believing the T=10 snapshot contained `account:42 = $100`. But B's write is at T=5 — *before* A's read. With only MVCC, nothing stops B from doing this. Once B commits, a reader re-doing A's scan at T=10 would see `$50`, not `$100`. A's read of `$100` was never real in hindsight.

That's a serializability violation: two histories can't be ordered consistently. We need to prevent B's write from happening at T=5, since that would retroactively change A's snapshot.

The rule: **a write at timestamp ts_w must not appear below any read that has already completed at ts_r ≥ ts_w.** Equivalently: every write must happen at a timestamp *greater than* any completed read of the same key.

How does the writer know about the reader? It looks up the timestamp cache.

---

## The data structure

```go
type Cache struct {
    reads    map[string]hlc.Timestamp
    lowWater hlc.Timestamp
    maxSize  int
}
```

- `reads`: for each key, the highest read timestamp ever recorded
- `lowWater`: a conservative floor — any key *not* in `reads` is treated as if it was read at this timestamp
- `maxSize`: the memory bound

Three operations:

```go
cache.Add(key, readTS)       // "someone read key at readTS"
cache.GetMax(key)            // highest recorded readTS, or lowWater if absent
cache.SetLowWater(ts)        // advance the floor (prunes entries ≤ ts)
```

### Why a low-water mark?

We can't remember every read forever. Memory is bounded. So entries have to be evicted eventually. But we can't just drop them silently — that would be saying "never read," which is optimistic. A writer would assume no push is needed. We'd break consistency.

The fix: when we evict an entry at timestamp T, we advance the low-water mark to T. From that moment on, every key *not* in the cache is assumed to have been read at T. That's conservative: sometimes the key wasn't actually read at T, and we over-push the writer. But it's safe — we never under-push.

This is the classic memory/accuracy tradeoff. Bounded memory costs us occasional unnecessary pushes. Unbounded memory is off the table. The low-water mark is how we bridge the gap.

---

## Walkthrough

Let's replay the anomaly from the top, now with the cache in the picture.

```
T=10:  Txn A  Get(account:42)
              → cache.Add("account:42", T=10)
              → returns "$100"

T=12:  Txn A  Commit

T=5:   Txn B  Put(account:42, "$50")
              → cache.GetMax("account:42") → T=10
              → writeTS (T=5) ≤ cachedReadTS (T=10) → PUSH
              → writeTS = T=10.Next() = T=11
              → MVCCPut at T=11

T=15:  Txn B  Commit (at T=11, not T=5)
```

B's write now sits at T=11, well above A's read at T=10. A's snapshot at T=10 is unchanged: it still sees `$100`. B's commit is also still valid — just at a slightly later timestamp.

The push is how the cache enforces consistency. It doesn't block writers or roll back readers. It just rewrites the writer's timestamp.

---

## Eviction in detail

### When does eviction happen?

On `Add`, if the cache is at capacity:

```go
if c.maxSize > 0 && len(c.reads) >= c.maxSize {
    c.evictOldestLocked()
}
c.reads[k] = timestamp
```

### What does `evictOldestLocked` do?

It scans the map for the entry with the lowest timestamp, deletes it, and advances `lowWater` to that timestamp:

```go
func (c *Cache) evictOldestLocked() {
    // Find the key with the smallest ts.
    var oldestKey string
    var oldestTS hlc.Timestamp
    first := true
    for k, ts := range c.reads {
        if first || ts.Less(oldestTS) {
            oldestKey = k; oldestTS = ts; first = false
        }
    }
    if !first {
        delete(c.reads, oldestKey)
        if c.lowWater.Less(oldestTS) {
            c.lowWater = oldestTS
        }
    }
}
```

O(n) per eviction. For a small cache (hundreds to thousands of entries), this is fine. A production implementation would use a min-heap or an ordered doubly-linked list for O(1) eviction — but that added machinery would obscure what the cache actually does, which is the point of this exercise.

### The `Add` fast paths

Two shortcuts avoid unnecessary work:

```go
// 1. The read is already covered by the floor — don't bother recording it.
if timestamp.LessEq(c.lowWater) {
    return
}

// 2. There's already an entry, and the existing one is newer or equal.
if existing, ok := c.reads[k]; ok {
    if existing.Less(timestamp) {
        c.reads[k] = timestamp
    }
    return
}
```

Shortcut 1 matters a lot once `lowWater` is non-trivially high: every old read no-ops rather than churning the map.

Shortcut 2 enforces the "highest wins" invariant: we only ever monotonically advance a key's timestamp.

---

## Subtleties

### Why is `GetMax` of an unknown key the low-water, not the zero value?

If we returned zero for unknown keys, a writer at `writeTS = 5` checking a never-seen key would find `cachedReadTS = 0` and decide "no push needed." But after an eviction, the key *may have been read at some higher timestamp and just evicted*. Returning the low-water mark captures that possibility.

The conservatism is asymmetric: we sometimes over-push (write goes to `lowWater.Next()` when nothing really blocks it), but we never under-push. Consistency is preserved.

### Why doesn't `SetLowWater` regress?

```go
if timestamp.LessEq(c.lowWater) {
    return
}
```

Once `lowWater` is set, lowering it would create phantom reads: keys we already treat as "read at lowWater=100" would suddenly be "unread again" if we dropped to lowWater=50. Any subsequent writer would miss the push, invalidating the snapshots we already pretended to cover. Monotonic advance is the only correct direction.

### Why the map eviction advances the low-water *even if* there were entries with higher timestamps in the map?

The low-water is a **minimum read age**, not a **global maximum**. It says: "everything evicted is covered by this floor." Keys still present in the map have their own (higher) timestamps — those are unaffected. A lookup does:

```go
if ts, ok := c.reads[k]; ok { return ts }   // explicit entry wins
return c.lowWater                            // floor for absent keys
```

So an explicit entry at T=50 stays at T=50 even if `lowWater` advances past T=50 due to some other key being evicted. The floor only matters for *absent* keys.

Wait — actually, if `SetLowWater(60)` is called, we prune the T=50 entry (that's what SetLowWater does). But **capacity-based eviction does not prune other entries**. That's an intentional asymmetry: capacity eviction removes one entry to make room for a new one and advances the floor minimally, while SetLowWater is a stronger operation that prunes everything at or below a new floor.

---

## What the cache is *not*

A few things worth making explicit:

- **The cache does not track writes.** Writers don't register themselves. Only reads go in.
- **The cache is not authoritative.** It's a safety net. The real consistency enforcement happens in the MVCC layer (intents, versioned timestamps). The cache exists to catch cases where a writer would otherwise retroactively break a reader's snapshot.
- **Entries are per-key, not per-range.** CockroachDB's real cache is an interval tree keyed by `[startKey, endKey)` — scans register entries for ranges, not individual keys. That's a scale optimization we don't need yet. We'll revisit in M4 when ranges show up.

---

## How the cache plugs into transactions (preview of Step 5)

In Step 5, every `Put` will go through a "check cache" gate:

```go
func (tc *TxnCoordSender) Put(key, value []byte) error {
    // Step 5: push writeTS past any cached read.
    cached := tc.tscache.GetMax(key)
    if tc.txn.WriteTimestamp.LessEq(cached) {
        tc.txn.WriteTimestamp = cached.Next()
    }

    // (existing Step 2 code: write intent, track key, persist record)
    if err := mvcc.MVCCPut(tc.engine, key, tc.txn.WriteTimestamp, value, &tc.txn.ID); err != nil {
        return err
    }
    tc.txn.AddIntentKey(key)
    return tc.writeTxnRecord()
}
```

And every `Get` will register the read:

```go
func (tc *TxnCoordSender) Get(key []byte) ([]byte, error) {
    val, err := mvcc.MVCCGet(tc.engine, key, tc.txn.ReadTimestamp, mvcc.ReadOptions{Txn: &tc.txn.ID})
    tc.tscache.Add(key, tc.txn.ReadTimestamp) // Step 5: record the read
    return val, err
}
```

That's it — three lines per operation. Step 5 also covers the "writer vs. newer committed value" case (push past any committed version newer than our write) and "reader vs. older intent" (push the writer's commit timestamp). The cache handles one of three conflict flavors; the other two we'll wire up together.

---

## Design choices & alternatives

### 1. Low-water mark vs. "absent = never read"

- **Chosen**: Absent keys return the low-water mark.
- **Alternative**: Absent keys return zero (i.e., "never read").

**Why low-water.** A cache has to evict eventually — memory is bounded. If we return zero for evicted keys, a writer consulting the cache finds `GetMax = 0` and skips the push. But the key might have been read at T=100 and just evicted. Skipping the push would retroactively invalidate that read. The low-water mark says "we've forgotten some things, but here's a floor everyone was *at least* covered by." The writer then pushes above the floor, over-pushing occasionally but never under-pushing.

This is a classic accuracy-vs-memory tradeoff. The low-water mark pays a small accuracy tax (occasional unnecessary push) to permit a bounded cache. Returning zero on eviction would be faster but would silently break consistency.

### 2. Bounded cache with eviction vs. unbounded growth

- **Chosen**: Bounded, with `maxSize` as a constructor parameter; `maxSize = 0` disables eviction.
- **Alternative**: Unbounded — keep every read timestamp forever.

**Why bounded.** Per-key entries grow linearly with the number of distinct keys ever read. Any long-running process on a real workload would OOM. We expose `maxSize = 0` as an escape hatch for tests that want deterministic behavior (no phantom pushes from evictions), but the default use case is bounded.

**Production alternative**: LRU with TTL. The entries most likely to cause over-pushes are very recent reads; very old ones don't matter because writers are unlikely to try to write in the distant past. Evicting by age (LRU) rather than "oldest timestamp" would be more sophisticated. We opted for the simpler "evict smallest timestamp" rule because it's easier to reason about — and easier to teach.

### 3. O(n) eviction scan vs. a priority queue / LRU list

- **Chosen**: O(n) map scan per eviction.
- **Alternative**: Priority queue (binary heap) for O(log n) extraction.
- **Alternative**: Doubly-linked list + map for O(1) LRU.

**Why O(n) scan.** At educational-project scale (hundreds to low thousands of entries), a scan is fast. The alternative data structures add complexity — a heap has to be kept in sync with the map on updates, an LRU list has list nodes and pointer bookkeeping. Both would obscure what the cache *does* with mechanics about how it stores things. When profiling shows the cache is a hot spot, we upgrade. Until then, clarity wins.

### 4. Per-key entries vs. interval tree for ranges

- **Chosen**: Per-key only.
- **Alternative**: Interval tree keyed by `[startKey, endKey)` — what CockroachDB actually uses.

**Why per-key.** Scans are rare at M1/M2 scope — there's no SQL layer yet, so callers do point reads. When ranges arrive in M4, a scan that currently calls `Add(key, ts)` per key would need to call `AddRange(start, end, ts)` and the cache data structure has to answer "what's the max ts that covers this key?" via an interval lookup. That's a non-trivial data structure (Cockroach uses an interval tree with coalescing). We're building up to it — the current per-key cache proves the basic semantics, the interval tree replaces the map when we need the scale.

### 5. Monotonic-only `SetLowWater` vs. allowing regression

- **Chosen**: `SetLowWater(t)` is ignored if `t < c.lowWater`.
- **Alternative**: Allow setting lower.

**Why no regression.** Once we promise "every absent key was read at ≥ lowWater," we can't take that back. Lowering the floor would turn previously-covered keys back into "absent", making them eligible to skip the push. That's exactly the retroactive-write anomaly we invented the cache to prevent. Monotonicity is a safety invariant, not a convenience.

### 6. Cache stores *reads* only, not writes

- **Chosen**: Only reads register.
- **Alternative**: Register writes too, so a later read knows about an earlier write.

**Why reads only.** The invariant we're maintaining is "writers don't retroactively break readers' snapshots." That's an asymmetric relationship — readers need protection *from* future writers. Writes don't need protection from later reads (a later read with a higher timestamp naturally sees the write via MVCC). Storing writes would double the cache pressure for no consistency benefit.

CockroachDB's cache actually does have a write component for a different reason — tracking what writes are recent to prevent certain contention patterns — but that's orthogonal to the "retroactive write" invariant. We'll revisit if we need it.

### 7. `sync.Mutex` vs. `sync.RWMutex`

- **Chosen**: Plain `Mutex`.
- **Alternative**: `RWMutex` to allow concurrent `GetMax` calls.

**Why Mutex.** `GetMax` is a single map lookup plus a timestamp comparison — microseconds of work. `RWMutex` has higher per-call overhead than `Mutex` and only wins when readers heavily outnumber writers *and* each read is long. Neither is true here. Simpler wins.

---

## Takeaways

1. **The timestamp cache prevents retroactive writes.** A writer at timestamp `ts_w` must push past any read of the same key at `ts_r ≥ ts_w`, otherwise the reader's snapshot becomes invalid in hindsight.

2. **Bounded memory requires a low-water mark.** Entries are evicted on capacity, but the floor tracks what we've forgotten. Any missing entry is assumed to have been read at the floor — conservative, but safe.

3. **The cache only ever advances.** Per-key timestamps only go up; the low-water only goes up; entries never come back. That monotonicity is what makes the cache safe to consult.

4. **This is a safety net, not a primary mechanism.** MVCC does the real consistency work. The cache catches the one edge case MVCC doesn't: a writer trying to slip a write in *below* a completed read.

Step 4 is next — write-write conflict resolution, where two transactions both try to write to the same key and one of them has to lose.
