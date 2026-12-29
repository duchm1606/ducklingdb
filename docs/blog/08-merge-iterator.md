# The MergeIterator: Turning Many Sorted Sources into One Read Path

*The MemTable is sorted. SSTables are sorted. But a database read does not care how many sorted sources exist underneath it. It wants one answer. The MergeIterator is the component that turns many sorted truths into one coherent view.*

> **DucklingDB Blog Series — Phase B: From Foundation to Full LSM**
> [05: MemTable](05-memtable.md) | [06: Why BasicKV Comes Next](06-why-basic-kv.md) | [06: Basic KV](06-basic-kv.md) | [07: Why SSTables Come Next](07-why-sstables.md) | **08: Merge Iterator**

---

Once an LSM tree grows beyond a single MemTable, reads stop being a lookup against one structure and become a question of reconciliation.

The active MemTable may have a newer value for a key. A recently flushed SSTable may have an older version. A deeper SSTable may still carry an even older copy. A delete in the MemTable may need to hide a value still living on disk. And a range scan should still return keys in sorted order as if all of that complexity did not exist.

That is the job of the MergeIterator.

It is one of the most important data structures in an LSM engine because it gives the read path a single ordered stream over many ordered sources. Without it, the storage engine would have the right pieces but no clean way to read across them.

## Why this component is needed at all

The MemTable taught us the first important rule of the LSM design: the newest mutable state should remain sorted. SSTables extended that rule onto disk: older immutable state is also stored in sorted order. That means each layer of the engine is individually well organized.

But that is not enough.

A real read does not care that the database is split into several individually sorted layers. It cares about the logical state of one key space. If key `a` exists in the MemTable and in two SSTables, the engine must return the newest visible version. If key `b` is deleted in the MemTable but still present in an older SSTable, the engine must surface the delete, not the stale value. If a range scan walks from `a` to `z`, it must do so once, in order, without duplicates and without leaking shadowed values.

This is the first place where the LSM tree becomes a genuine multi-source system.

The MergeIterator exists because sorted sources alone are not enough. We also need a mechanism that knows how to combine them according to recency.

## The problem after SSTables arrive

Before SSTables, `BasicKV` could answer reads from the MemTable alone. That was easy because the newest state existed in one place. Once SSTables exist, that simplicity disappears.

Now imagine a read path like this:

- active MemTable
- immutable MemTable created during a recent flush
- L0 SSTables
- L1 and below SSTables

Every one of those sources can be sorted internally. But the read path must still answer one question: what is the next key in the unified logical order, and which source’s value should win for that key?

The hard part is not sorting one source. The hard part is merging many already-sorted sources while respecting LSM priority rules.

That is exactly the same kind of problem merge sort solves in algorithms, but with an important extra rule: when duplicate keys appear, the newer source wins.

This is why the MergeIterator is not just a convenience wrapper. It is the logic that makes layered sorted storage behave like one database.

## The core idea

The MergeIterator takes several iterators, each already sorted, and produces one sorted stream.

At any moment, each source iterator is either:

- invalid,
- or positioned at some current key.

The MergeIterator compares those current keys and chooses the smallest one as the current winner. If two or more sources point at the same key, the lower-indexed source wins because it is newer.

That is the whole idea in one sentence:

the smallest key wins, but for duplicate keys, the newest source wins.

Everything else in the MergeIterator is just the operational machinery needed to preserve that rule across `Seek`, `Next`, and `Prev`.

## A concrete example

Suppose we have three sources:

```text
MemTable:    a=1   c=3   e=5
SSTable L0:  a=0   b=2   d=4
SSTable L1:  a=X   b=Y   c=Z   f=6
```

Each source is sorted. But the database does not want three sorted streams. It wants one merged stream:

```text
a=1  b=2  c=3  d=4  e=5  f=6
```

Notice what happened.

Key `a` existed in all three sources, but the MemTable won because it is newest.

Key `c` existed in the MemTable and in L1, and again the MemTable won.

Key `b` existed only in older sources, so the L0 value won over the deeper L1 value.

This is why the MergeIterator needs source ordering, not just key ordering. Sortedness tells it what key comes next. Source priority tells it which version of that key is visible.

## Why the MergeIterator must expose tombstones

This is one of the most important design decisions in the whole read path.

The MergeIterator does **not** hide tombstones.

That may seem surprising at first. User-facing reads usually do want deleted keys hidden. But the raw merge layer cannot safely erase them because tombstones are not just presentation details. They are part of the storage truth.

If the newer source contains a tombstone for key `b`, and an older source contains `b = 2`, then the correct merged result for `b` is the tombstone. That tombstone is the thing that prevents the old value from leaking back into visibility.

This is why the merge layer must surface tombstones. A separate wrapper, often called something like `DeletedFilterIterator`, can hide them for end-user iteration. But the raw merge itself must preserve them because later stages, especially compaction, need to see them.

This is the same principle we already learned from the MemTable: internal truth and user-facing presentation are not always the same thing.

## How it works conceptually

The MergeIterator works in three conceptual phases.

First, it positions all source iterators. On `Seek(key)`, every sub-iterator performs its own seek to the first key greater than or equal to the target. That means after seek, every source is now pointing at its best candidate for the merged stream.

Second, it picks the winner. It compares the keys of all currently valid sources. The smallest key wins. If two sources point at the same key, the lower source index wins because it is newer.

Third, when moving forward, it advances the winner and any other iterators that were sitting on the same key. This deduplication step is critical. If the winner key is `b` and another source also points at `b`, the merge cannot return `b` twice. It must advance the losers past that duplicate key so the next winner search sees the next logical entry.

This process repeats for every step through the merged stream.

Conceptually, that is all the MergeIterator is doing: align sources, choose winner, deduplicate, repeat.

## Why source order matters more than file level names

An elegant part of the MergeIterator design is that it does not fundamentally care whether a source is a MemTable, an immutable MemTable, an L0 SSTable, or an L1 SSTable. What matters is that the caller provides them in newest-to-oldest priority order.

This is powerful because it keeps the iterator generic.

The merge logic does not need special cases like “if source is MemTable, prefer it” or “if source is L0, compare timestamps differently.” It only needs a convention: lower source index means newer data.

That convention keeps the implementation small while still capturing the full LSM recency rule.

This is one of the reasons the MergeIterator is such a good abstraction. It transforms many different physical structures into one simple logical rule.

## Why a simple concatenation of iterators would fail

A useful way to appreciate the MergeIterator is to imagine the wrong alternative.

Suppose we simply iterated the MemTable to exhaustion, then the newest SSTable, then the next SSTable, and so on. That would preserve each source’s local order, but it would destroy global order. A range scan would return keys in chunks rather than in one sorted stream.

Even worse, duplicate keys would appear several times, and tombstones would not reliably hide older values unless every caller manually remembered all previously seen keys. That would push the deduplication problem upward into every part of the engine.

The MergeIterator solves this once at the correct level.

That is usually a sign that a component is fundamental rather than ornamental. If you remove it, complexity does not disappear; it spreads everywhere else.

## Why this is one of the defining structures of the LSM tree

The MemTable is where writes first become ordered state.

The SSTable is where ordered state becomes persistent.

The MergeIterator is where several ordered states become one visible key space.

That is why this component matters so much. It is the bridge between a collection of sorted runs and the illusion that the database is one coherent map.

Without the MergeIterator, an LSM engine can write data to many sorted places, but it cannot read them back as one logical dataset.

This is also why the MergeIterator naturally sits at the center of so many later features. Point reads use it. Range scans use it. Deleted filtering wraps it. Compaction logic is conceptually a form of merge built from the same underlying idea. Once this component is correct, a large part of the read path architecture becomes possible.

## How DucklingDB starts implementing it

In DucklingDB, the first step is intentionally small.

The initial `MergeIterator` stores a slice of source iterators and a current winner index. It already knows how to compare valid sources, pick the smallest key, and break ties in favor of the lower source index. That gives us the core priority rule in executable form.

What is still missing at this stage is the movement logic:

- `Seek` to position all sources,
- `Next` to advance the winner and deduplicate,
- `Prev` to support reverse traversal.

That is exactly the right incremental path. Before we implement movement, we make the winner-selection rule explicit and correct. Once that rule is stable, the rest of the iterator logic has a clear foundation.

This is the same discipline we used for the MemTable and SSTable work: isolate the central invariant first, then build behavior around it.

## The deeper lesson

The MergeIterator teaches one of the deepest lessons in LSM design: storage systems are not only about where data is written, but about how many versions of the same key can coexist across layers and still produce one correct answer.

The write path makes that coexistence possible. The merge path makes it intelligible.

That is why this component deserves so much attention. It is not just a utility for iteration. It is the read-time logic that reconciles the layered history of the LSM tree into one visible present.

## Closing thought

If SSTables are what let the engine scale beyond RAM, the MergeIterator is what lets that scaled-out state still behave like one ordered key-value store.

It is the component that makes “many sorted sources” feel like “one database.”

That is why we build it carefully, and why we build it before moving deeper into compaction and full LSM behavior.
