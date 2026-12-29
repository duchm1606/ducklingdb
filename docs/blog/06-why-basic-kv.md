# Why BasicKV Comes Next

*The Engine interface gives us a contract. The WAL gives us durability. The MemTable gives us fast ordered state. BasicKV is the moment those parts stop being ingredients and start behaving like a database.*

> **DucklingDB Blog Series — Phase A: KV Fundamentals**
> [01: 9 Design Decisions](01-storage-foundation-design.md) | [02: Engine Interface](02-engine-interface.md) | [03: Entry Encoding](03-entry-encoding.md) | [04: Write-Ahead Log](04-write-ahead-log.md) | [05: MemTable](05-memtable.md) | [06: Basic KV](06-basic-kv.md)

---

When you build a storage engine from scratch, there is a strange period where you have several important components, but you do not yet have a system.

You might already have a clean `Engine` interface. You might already know how to encode entries into bytes. You might already have a write-ahead log that survives crashes and a MemTable that can answer point reads and sorted scans in memory. Each of those pieces is meaningful. Each of them teaches a real storage-engine idea. But until they are composed into one concrete engine, they remain isolated truths.

That is why BasicKV should come next.

BasicKV is the first time the storage foundation becomes operational. It is the point where durability, in-memory state, and abstraction boundaries stop being separate lessons and become one executable write path. If the earlier chapters taught us the vocabulary of the storage engine, BasicKV is the first complete sentence.

## The problem with stopping at the parts

There is a natural temptation to move directly from the WAL and MemTable into SSTables, flushing, compaction, and the rest of the full LSM tree. Those pieces are exciting, and they feel closer to a “real database” because they involve immutable files, multiple levels, and large-scale data movement.

But skipping BasicKV would be a mistake.

The reason is that a storage engine is not just a set of data structures. It is a set of guarantees about how those structures interact. The most important bugs in databases often live at the boundaries: what happens if the process crashes after one component updates but before another does, what state is considered authoritative, and how recovery reconstructs the world.

The WAL by itself cannot answer the everyday question a database must answer: what is the value of this key right now? The MemTable by itself cannot survive a crash. The interface by itself cannot prove that our abstraction is implementable in a clean way. What we need next is the smallest possible engine that combines those concerns correctly.

That engine is BasicKV.

## What BasicKV is

BasicKV is a durable, in-memory key-value engine built from three components:

1. the `Engine` contract,
2. a write-ahead log,
3. a MemTable.

That description sounds almost too simple, but it captures the essence of the step. BasicKV is not trying to be the final LSM engine. It does not yet have SSTables, level management, compaction, bloom filters, or background flushes. Its role is narrower and more important than that.

BasicKV proves that the foundation is sound.

It shows that we can take a mutation from the outside world, make it durable, make it visible in memory, replay it after a crash, and expose it through the same `Engine` interface that upper layers will depend on later. That is the first fully coherent storage story in the project.

## Why this step matters architecturally

DucklingDB is being built as a layered system. The storage engine sits under MVCC, transactions, and later under the distributed pieces. Every layer above storage assumes that the engine below it behaves consistently. If the write path is wrong at the bottom, everything above it becomes harder to reason about. A bug in the storage foundation starts looking like a bug in MVCC or in transaction handling, even when those layers are innocent.

BasicKV narrows the uncertainty.

Before we add SSTables and compaction, we want one checkpoint where we can say with confidence: writes are durable, reads are correct, deletes behave consistently, restart recovery works, and the `Engine` abstraction is real rather than theoretical. That confidence is what lets the next stages of the storage engine remain understandable.

Without BasicKV, later work would be built on trust. With BasicKV, later work is built on evidence.

## The role of the Engine contract

The `Engine` interface is the load-bearing abstraction in the storage layer. It tells upper layers that they are talking to a sorted key-value engine, not to one specific implementation detail. That means MVCC, transactions, and future distributed code can depend on behavior instead of depending on a concrete `BasicKV` type.

But there is a subtle engineering truth here: an interface is only as good as the first real implementation that exercises it.

Until BasicKV exists, the `Engine` contract is mostly a design claim. It says, “this is how the storage layer should look.” Once BasicKV implements it, the claim becomes testable. We learn whether the methods are sufficient, whether they fit naturally with recovery and mutation logic, and whether the abstraction hides the right details.

That is one reason BasicKV is important. It validates not only the code we have written, but the boundary we have chosen.

## The role of the WAL inside BasicKV

The write-ahead log gives BasicKV durability. Its role is simple in wording and profound in consequence: every mutation must be written to the log before the MemTable is updated.

That ordering is the core safety rule of the engine.

If we updated the MemTable first and crashed before the WAL append became durable, the engine would have briefly exposed a state that recovery could never reconstruct. That is exactly the kind of inconsistency storage engines exist to prevent.

In BasicKV, the WAL answers the question, “what state can we recover after a crash?” It is not optimized for lookup. It is not a convenient index. It is the durable history of accepted writes. On startup, replaying the WAL reconstructs the in-memory state. That replay step is what turns crash safety from a promise into a mechanism.

This is why the WAL matters so much in BasicKV. Before this step, the WAL is an isolated durable log. After this step, it becomes part of a usable engine.

## The role of the MemTable inside BasicKV

If the WAL is the durable memory of what happened, the MemTable is the live picture of what is true right now.

That distinction is worth keeping precise. The WAL records events. The MemTable serves state. The WAL is good at append and replay. The MemTable is good at point lookups, ordered iteration, and exposing tombstones. BasicKV needs both because a database must be both recoverable and queryable.

Once a write is durably recorded in the WAL, the same mutation is applied to the MemTable. That gives the engine a fast, current view of the database. Reads consult the MemTable because it contains the newest known state. Recovery rebuilds the MemTable because the WAL is the durable source behind it.

This means the MemTable is not just a temporary optimization. It is the active frontier of the engine’s truth. BasicKV is the first place where we see that role clearly in running code.

## Why tombstones still matter here

It might seem that tombstones only become truly necessary once SSTables exist, because tombstones are usually introduced to stop deleted keys from leaking through from older disk levels. That is true in the full LSM engine, but it is still important that BasicKV uses the same deletion model.

The reason is consistency.

If `Delete` physically removed keys in BasicKV but later became tombstone-based in the full LSM engine, the meaning of deletion would change as the project evolved. That would make tests, mental models, and upper-layer behavior harder to reason about. By keeping tombstone semantics from the start, DucklingDB establishes the correct storage meaning early: deletion is a logical state first, and only later a physical cleanup concern.

This matters because good database design is often about preserving the right semantics even in the simpler early phases. BasicKV is intentionally small, but it should still teach the same truths that the full engine will rely on.

## BasicKV is the first real write path

The most important thing BasicKV gives us is a coherent write path.

When a client calls `Put`, the engine takes a lock, appends an entry to the WAL, waits for that append to become durable, then updates the MemTable. When a client calls `Delete`, the same pattern applies, except the MemTable receives a tombstone instead of a live value. When the process starts again after a crash, the engine replays the WAL into an empty MemTable and recovers the exact latest state.

That sequence is what makes the storage engine feel real.

Before BasicKV, we know each piece in theory. After BasicKV, we can point to one concrete path from API call to durable state to recovery. This is the first time the storage foundation becomes operational rather than merely educational.

## Why not jump directly to SSTables

Because discipline matters.

SSTables and compaction add a different class of complexity. They bring immutable file formats, flush scheduling, multi-source reads, merge logic, and metadata management. Those are all important, but they also multiply the number of possible failure points. If a read returns the wrong value in a system with WAL, MemTable, SSTables, and compaction all active, the debugging space is much larger.

BasicKV keeps that space small.

If a write fails, the problem is in the WAL or MemTable composition. If recovery fails, the problem is in replay. If a read is wrong, the problem is in the current in-memory state. There are fewer moving parts, which makes correctness easier to establish.

This is the engineering role of BasicKV: it is a controlled checkpoint before the architecture expands.

## What each BasicKV component proves

It is useful to think of BasicKV as a set of proofs.

The `Engine` contract proves that the storage layer can be expressed as an abstraction suitable for upper layers.

The WAL proves that mutations can survive failure and be replayed into live state.

The MemTable proves that the engine can expose the newest state quickly and in sorted order.

The composition rule — WAL first, MemTable second — proves that durability and visibility can coexist without contradiction.

Replay on startup proves that the in-memory state is genuinely derived from durable intent rather than being a separate, fragile truth.

Taken together, these are stronger than any one isolated component. BasicKV is valuable because it proves the pieces work *together*.

## Why BasicKV is intentionally incomplete

One of the most important engineering habits in a project like DucklingDB is knowing which kind of incompleteness is healthy.

BasicKV is incomplete in the right way. It does not pretend to solve scaling, long-term persistence layout, or compaction. It solves a smaller and more foundational problem: can we build a storage engine that is durable, queryable, restart-safe, and shaped around the correct abstractions?

That is enough for this stage.

In fact, it is better than enough. It is exactly the right amount of system to validate before adding more machinery. A good intermediate system isolates one essential idea and proves it with as little noise as possible. For DucklingDB, that essential idea is simple and deep: durable writes plus mutable ordered state.

BasicKV is the first full embodiment of that idea.

## What BasicKV unlocks next

Once BasicKV exists, the rest of the roadmap becomes easier to build and easier to trust.

It gives MVCC a real `Engine` implementation to sit on.

It gives the test suite a concrete storage engine with restart and replay behavior.

It gives the future full LSM engine a baseline. Once SSTables are added, we will know exactly which behaviors are new and which were already proven.

It also gives us a place to introduce batch semantics cleanly, since grouping writes only makes sense when the full write path already exists.

In other words, BasicKV is not only a destination. It is a launchpad.

## Closing thought

The reason to implement BasicKV next is not that it is glamorous. It is that it is the smallest system that proves the storage architecture is alive.

Before BasicKV, we have parts.
After BasicKV, we have an engine.

That engine is still simple. It still keeps everything in memory. It still lacks SSTables, compaction, and the rest of the full LSM tree. But it already embodies the most important storage truth in the design: writes are durable before they are visible, and visible state can be reconstructed after failure.

That is the moment the foundation becomes real.
