# The MemTable Design Philosophy: Why This Shape Fits an LSM Tree

*A MemTable is easy to underestimate. It looks small compared to SSTables and compaction, but it is the first place where an LSM Tree stops being a theory and becomes a working storage engine. In DucklingDB, we implemented the MemTable as a skip list. This post is about why.*

> **DucklingDB Blog Series — Phase A: KV Fundamentals**  
> [01: 9 Design Decisions](01-storage-foundation-design.md) | [02: Engine Interface](02-engine-interface.md) | [03: Entry Encoding](03-entry-encoding.md) | [04: Write-Ahead Log](04-write-ahead-log.md) | [05: MemTable](05-memtable.md) | **05a: MemTable Design Philosophy** | [06: Basic KV](06-basic-kv.md)

---

## Introduction

When people first learn LSM Trees, they usually focus on the dramatic parts: immutable SSTables, compaction, multi-level storage, read amplification, bloom filters. Those are the pieces that look like “database engineering.” The MemTable can seem modest by comparison, almost like a temporary buffer on the way to the real machinery.

That impression is wrong.

The MemTable is the active top layer of the LSM Tree. It is where fresh writes become readable state. It is where deletes stop being application-level intent and become storage-level truth. It is where the write path shifts from sequential durability in the WAL to ordered state in memory. If the MemTable is wrong, the whole LSM design becomes brittle. If it is right, the later layers feel like natural extensions rather than unrelated subsystems.

This post is not about how to code the MemTable line by line. It is about why DucklingDB’s MemTable has the shape it does, and why each element of that shape matters.

---

## 1. Why the WAL is not enough

The write-ahead log gives us durability. That is its job, and it does that job well. Every write is appended to a sequential file, and after a crash we can replay the log to reconstruct the latest state.

But the WAL is a terrible structure for answering the question a database gets asked most often: “what is the current value of this key?”

The WAL remembers history. It does not present state. To answer a lookup from the log alone, we would need to scan or replay operations until we discover the latest entry for that key. That is acceptable during recovery, but unacceptable on the live read path.

So the MemTable exists because the WAL solves only half of the write path. The WAL makes writes durable. The MemTable makes them queryable.

That separation is not accidental. It reflects a deeper storage-engine pattern: one structure captures durable intent, another presents current truth. The MemTable is the first in-memory view of truth after the durable log.

---

## 2. Why the MemTable must be ordered

If the only operation a storage engine needed was point lookup, a hash map would be tempting. It gives fast access, it is simple, and most programmers already trust it. But an LSM Tree is not built around isolated point lookups. It is built around sorted runs.

That one phrase—sorted runs—explains almost everything.

SSTables are sorted. Flushes from memory to disk must preserve sorted order. Merge iterators depend on sorted order. Compaction is a merge of sorted streams. Range scans need sorted order. MVCC layering later depends on sorted key organization too.

So the MemTable cannot be merely “fast.” It must be structurally compatible with the rest of the engine. If it were unordered, we would spend the rest of the architecture paying conversion costs: sorting at flush time, reshaping for merge, compensating during scans. That would make the MemTable a foreign body inside a system whose native language is order.

DucklingDB’s MemTable is ordered because the LSM Tree itself is ordered. The MemTable is not a cache in front of the real design. It is the newest instance of the same design.

---

## 3. Why DucklingDB chose a skip list

There are several valid ways to represent an ordered in-memory structure. A sorted slice is a classic teaching choice because it is easy to understand. A balanced tree gives logarithmic operations with deterministic structure. A skip list takes a probabilistic path to the same destination.

DucklingDB chose the skip list because it strikes the right balance between architectural fit and implementation complexity.

The most important thing about a skip list is not that it is probabilistic. The most important thing is that it keeps the structure ordered while making inserts and lookups expected O(log n). A sorted slice also keeps order, but every insertion may require shifting everything after the insertion point. That can be fine for tiny systems or purely educational steps, but the MemTable in DucklingDB is meant to look like the top layer of a real LSM engine, not a temporary teaching scaffold.

The skip list also matches the future better. Production LSM engines such as LevelDB, RocksDB, and Pebble all use skip-list-based MemTables or close relatives. DucklingDB is not implementing Pebble’s arena allocator or lock-free reader model today, but choosing the same general data-structure family means the architecture does not need to be rethought later.

In other words, the skip list is not just an optimization choice. It is a commitment to the right structural shape early.

---

## 4. Why the MemTable starts with a head sentinel

One of the simplest elements in the implementation is also one of the most important: the head sentinel node.

The head is not a real key. It is a fixed starting point for every search. It owns the full maximum height of the skip list, even when the MemTable is empty. This design has a quiet but powerful effect: every traversal starts from a stable anchor, and the empty-state logic is not a special case.

Without a sentinel, insertion and search code becomes cluttered with conditional branching. With a sentinel, the structure has a permanent top-left corner. That makes the skip list feel more like a geometric object than a bag of nodes.

This is good storage-engine design. A component becomes easier to trust when its empty state is not fundamentally different from its non-empty state.

---

## 5. Why nodes have levels instead of one next pointer

At first glance, a skip list node can look like a linked-list node that was made unnecessarily complicated. Why not just keep one forward pointer and scan from the start?

Because the purpose of the skip list is to avoid paying linear cost for ordered search.

The levels inside a node are the search accelerators. The bottom level is the full ordered list. The higher levels are shortcuts that allow the search to skip ahead and then drop down when it would overshoot. This produces the characteristic top-down traversal pattern of the skip list.

What matters philosophically is that the extra levels do not change the truth of the structure. They only change how quickly we arrive at it. Level 0 is the canonical ordered list. The higher levels are a search index over the same state.

That separation is elegant. It means iteration can stay simple—just walk level 0—while search gets acceleration without requiring a second independent data structure.

---

## 6. Why node height is random

A skip list does not rebalance like a tree. It uses randomness to produce a balanced-enough structure over time.

That can sound suspicious the first time you see it. Engineers are often trained to trust explicit invariants more than probability. But skip lists work precisely because they trade strict balancing rules for a much simpler maintenance model while preserving excellent expected behavior.

Each inserted node gets a random height. Most nodes stay short. A smaller number rise higher. A very small number become tall towers. The result is a layered structure where searches can move quickly across the top and refine near the bottom.

The philosophical value here is simplicity. The MemTable needs ordered mutation, not tree rotations and rebalancing cases. Random levels give us a compact implementation that stays faithful to the access patterns the LSM Tree needs.

---

## 7. Why `findPath` exists

The method that best reveals the MemTable’s internal philosophy is `findPath`.

On the surface, it is just a helper. In reality, it expresses the core mental model of a skip-list-backed MemTable: search first, mutate second.

`findPath` walks the structure from the highest active level downward. At each level, it moves forward while the next key is still less than the target. Then it records the node it stopped at as the predecessor for that level.

This is important for two reasons.

First, it lets the MemTable answer “does this key already exist?” That powers `Get` and overwrite logic.

Second, it records exactly where a new node belongs at every level. That means insertion does not need to retrace the structure. The search phase hands the mutation phase the full splice plan.

That is why `findPath` is so central. It is not just an optimization helper. It is the bridge between ordered search and ordered mutation.

---

## 8. Why `insertNode` is its own operation

Once the search path is known, insertion becomes mechanical. But that mechanical step is important enough to deserve its own helper.

`insertNode` exists because search and rewiring are conceptually different jobs.

The search path answers where the new node belongs. The insertion step answers how the structure is updated without breaking invariants. That includes:

- linking the new node into each level it participates in,
- extending the MemTable’s active height if the node is taller than anything seen before,
- maintaining the backward pointer at level 0,
- and updating the tail pointer when insertion happens at the end.

This separation is good design because it keeps the invariants legible. A storage-engine data structure becomes much easier to reason about when the “discover structure” phase and the “rewrite structure” phase are not collapsed into one tangled function.

---

## 9. Why deletes become tombstones instead of removal

This is the most important design choice in the MemTable, and arguably the first truly database-shaped idea in the whole implementation.

In an ordinary in-memory map, delete means removal. In an LSM Tree, delete means shadowing.

The reason is simple. The MemTable is not the only layer where a key can exist. Older values may already have been flushed into SSTables. If a delete operation simply removes a key from the active MemTable, then a future read can fall through and rediscover an older value on disk. The deletion would appear to have failed.

So DucklingDB does not remove deleted keys from the MemTable. It turns them into tombstones. A tombstone is not an absence of information. It is explicit information: “this key is deleted, and that deletion is newer than anything below it.”

That is why even deleting a key that does not exist in the current MemTable still inserts a tombstone. The MemTable is not reasoning only about its own local contents. It is reasoning as the newest visible layer of the database.

This is the moment where the MemTable stops behaving like a collection and starts behaving like a storage engine.

---

## 10. Why `Get` has three outcomes instead of two

The three-way return from `Get` is a direct consequence of tombstones.

An ordinary lookup often answers one binary question: found or not found. But the MemTable must distinguish three states:

1. the key is not present in this MemTable,
2. the key is present as a live value,
3. the key is present as a tombstone.

That third case matters deeply. A tombstone is not the same as a miss. A miss says “I have no opinion; ask older layers.” A tombstone says “the latest state is deletion; do not ask older layers.”

This is why the MemTable API is slightly richer than a naive key-value structure. It has to communicate not just state, but visibility semantics across layers.

Once you understand the three-way `Get`, you understand why LSM trees need tombstones at all.

---

## 11. Why the iterator walks level 0

The MemTable iterator is deliberately simple. It does not use the higher levels of the skip list for traversal. It walks level 0.

That is the right design because level 0 is the complete ordered truth of the structure. The higher levels are shortcuts for search. They are not the canonical sequence of records.

This is a subtle but important principle: a good data structure often has one authoritative representation and several accelerators around it. In the MemTable, the authoritative ordered record stream is level 0. Iteration should expose that stream directly.

This matters for more than just aesthetics. Flushes, scans, and future merge logic all want a clean, stable, ordered sequence. Walking level 0 gives them exactly that.

---

## 12. Why the iterator exposes tombstones

At first, this can feel counterintuitive. If tombstones mean “deleted,” why should an iterator show them?

The answer is that the MemTable iterator is an internal engine iterator before it is a user-facing one.

The storage engine needs to see tombstones because tombstones are part of the truth the MemTable is storing. Flush logic must write them out. Merge logic must let them shadow older values. Compaction must eventually decide when they can be dropped. If the iterator hid tombstones, it would be presenting a nicer surface but a false model of the data.

This is one of the most important distinctions in storage systems: internal iteration must expose semantic truth, not just user-friendly visibility.

DucklingDB’s MemTable iterator includes tombstones because the storage engine needs the full story.

---

## 13. Why backward pointers exist

The skip list could function for forward search without backward pointers. But DucklingDB stores a backward pointer at level 0 anyway.

Why?

Because reverse iteration matters, and because it is cheaper to preserve reverse navigation during mutation than to reconstruct it later.

The iterator’s `Prev` method becomes trivial when each node already knows its predecessor on the base list. That keeps reverse movement symmetric with forward movement and avoids building special reverse-search logic.

This is a small design choice, but it reflects a recurring theme in good storage-engine code: preserve useful structure while you are already mutating the data, instead of forcing later readers to recover it expensively.

---

## 14. Why `Size` and `Len` are both needed

At first glance, `Size` and `Len` can look like bookkeeping details. But they represent two different operational truths.

`Len` tells us how many logical entries the MemTable currently holds, including tombstones. This is useful for reasoning about behavior and testing structural expectations.

`Size` tells us approximately how much memory-shaped payload the MemTable is carrying. That is the number the engine will eventually use to decide when the active MemTable should be frozen and flushed into an SSTable.

Those are different concerns. One is about structure. The other is about lifecycle.

A MemTable is not just a container of entries. It is a mutable run under construction. `Size` is how the engine knows when that run should stop growing and become immutable disk state.

---

## 15. Why this MemTable is intentionally not “fully production”

DucklingDB’s MemTable is realistic in structure, but intentionally modest in optimization.

It does not use arena allocation. It does not implement lock-free readers. It does not yet enforce a memory budget internally. It does not support range tombstones. Those are all worthy production concerns, but adding them too early would blur the design instead of clarifying it.

This is an important part of the philosophy too. A teaching storage engine should preserve the architecture even when it postpones the optimizations.

That is why DucklingDB chose a skip list but kept the implementation straightforward. The goal is to expose the right shape of the solution before chasing the hardest version of it.

---

## 16. The bigger picture

If you zoom out, the MemTable is doing three jobs at once.

It is the first readable layer above the WAL.

It is the newest sorted run in the LSM Tree.

And it is the structure that teaches the engine how to represent recency, deletion, and ordered traversal before any data reaches disk.

That is why the MemTable matters so much. It is not merely buffering writes. It is giving fresh writes their first durable meaning in the architecture. Once a write exists in the WAL and is reflected in the MemTable, the database can treat it as both safe and visible.

Everything later in the LSM Tree—SSTables, merge iterators, compaction—builds on that foundation.

---

## Conclusion

The design philosophy of DucklingDB’s MemTable can be summarized in one sentence:

**make the newest layer of the LSM Tree ordered, explicit, and semantically honest.**

Ordered, because the rest of the engine is ordered.

Explicit, because deletes must become tombstones rather than silent removals.

Semantically honest, because internal iterators and lookups must expose the real truth of the newest layer, not a cleaned-up version of it.

That is why the MemTable is a skip list. That is why it has a head sentinel, random levels, a search path helper, splice logic, tombstones, three-way `Get`, and tombstone-visible iteration. None of those choices are decorative. They all come from the same idea: the MemTable is the active frontier where LSM semantics begin.

And once you see it that way, the MemTable stops looking like a helper structure and starts looking like what it really is: the first living layer of the database.
