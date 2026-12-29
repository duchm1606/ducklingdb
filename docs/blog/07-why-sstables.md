# Why SSTables Come Next

*The WAL gives us durability. The MemTable gives us fast ordered state. BasicKV proves the write path works. SSTables are the next step because memory is not a long-term storage strategy.*

> **DucklingDB Blog Series — Phase A to Phase B Transition**
> [04: Write-Ahead Log](04-write-ahead-log.md) | [05: MemTable](05-memtable.md) | [06: Why BasicKV Comes Next](06-why-basic-kv.md) | [06: Basic KV](06-basic-kv.md) | **07: Why SSTables Come Next**

---

At this point in DucklingDB, we have something important: a real storage foundation.

We have an `Engine` interface that defines the boundary the rest of the system will depend on. We have a write-ahead log that makes writes durable before they become visible in memory. We have a MemTable that keeps the newest state in sorted order, complete with tombstone semantics. And we have BasicKV, the first concrete engine that wires those parts together into something crash-safe and queryable.

That is a real milestone.

But it is not the final shape of the storage engine. It is the foundation beneath it.

The reason SSTables come next is that the system we have now is correct, but it is not sustainable. BasicKV proves that the write path works. SSTables are what make that write path scale beyond RAM.

## What the foundation already solved

It is worth being precise about what we have accomplished before asking for the next layer.

The `Engine` contract solved the abstraction problem. Upper layers do not need to know about skip lists, WAL files, or later about SSTable block formats. They can program against a sorted key-value engine.

The write-ahead log solved the durability problem. Once a write is appended and fsynced, crash recovery can replay it. That means the engine has a durable record of accepted mutations.

The MemTable solved the current-state problem. Instead of scanning the WAL to reconstruct the newest value for a key every time, the engine maintains an ordered in-memory representation of the latest state. Reads become fast. Iteration becomes ordered. Tombstones become explicit.

BasicKV solved the composition problem. It proved that WAL-first, MemTable-second produces a coherent and recoverable engine. It gave us a complete write path, a complete restart story, and the first concrete implementation of the `Engine` interface.

That is a strong foundation. But it still leaves a very serious limitation in place.

## The problem BasicKV does not solve

BasicKV keeps everything in memory.

That is acceptable as a checkpoint. It is excellent for validating correctness. It is even useful for higher-layer prototyping because the engine is already durable and logically consistent. But it is not a viable long-term storage design.

The MemTable is supposed to be the mutable frontier of the LSM tree, not the entire database.

If the only persistent structure in the engine is the WAL, then over time two bad things happen.

First, memory usage grows without bound. Every key that has ever been written and not compacted away remains in the MemTable. If the workload writes ten gigabytes of data, the engine eventually needs roughly ten gigabytes of RAM just to keep the latest state in memory.

Second, recovery cost grows with that same history. On restart, the engine must replay the entire WAL into a fresh MemTable. The more writes have accumulated, the longer startup takes and the more memory pressure replay creates.

This means BasicKV is correct but not sustainable. The design needs a way to preserve the ordered state we care about without requiring the entire dataset to remain mutable and resident in RAM.

That is exactly what SSTables are for.

## What an SSTable really is

An SSTable is an immutable, sorted file on disk.

That sentence contains most of the reason we need it.

It is **on disk**, which means the engine can move older state out of RAM while keeping it queryable.

It is **sorted**, which means it matches the ordered worldview established by the MemTable and the rest of the LSM design. Point lookup becomes a search problem instead of a scan problem. Range reads remain natural.

And it is **immutable**, which means once written, it does not need in-place updates. Readers can trust it. Writers do not need to coordinate around changing internal structure. Compaction can replace old files with new files instead of mutating them.

The SSTable is not a replacement for the MemTable. It is what the MemTable becomes once it is no longer the active write target.

## The deeper reason SSTables are needed

The LSM tree is built around a simple but powerful separation of concerns.

Fresh writes land in a mutable in-memory structure because mutation is easiest there.

Older data lives in immutable sorted files because persistence is safest and cheapest there.

BasicKV currently has only the first half of that design. The MemTable is present, but the immutable disk representation is missing. Without SSTables, the engine has no way to graduate data from “hot mutable state” into “stable queryable history.”

That graduation step is not an optimization. It is the essence of how an LSM tree controls memory while preserving write efficiency.

Once you see it this way, SSTables stop looking like just another file format. They are the structure that lets the MemTable remain small on purpose.

## Why the WAL is not enough as long-term storage

A common beginner question is whether the WAL itself could simply serve as the persistent disk representation. After all, it already contains the data, and recovery can replay it.

The problem is that the WAL is organized by time, not by key.

Logs are excellent for append. They are terrible as permanent lookup structures. To answer “what is the value of key X?” from a large log, you have to search through history. To answer a range query from a log, you have to reconstruct and sort state externally. To handle old overwritten values and tombstones efficiently, you need a structure that reflects the ordered key space rather than only the order of arrival.

That is why the engine needs both a WAL and SSTables. The WAL records intent durably. SSTables preserve state in a query-friendly layout.

The WAL is the recovery mechanism. The SSTable is the long-term storage structure.

## Why the MemTable is not enough as long-term storage

The MemTable is sorted and queryable, which makes it much closer to the shape we want than the WAL. But it is still the wrong final resting place for data.

The MemTable is mutable. Mutation is convenient, but it comes at a cost. Mutable structures must remain in memory. They require update logic, allocator pressure, and in the future may require concurrency control. None of that scales well as the permanent representation of all data.

The MemTable should therefore be understood as a staging area for the newest writes, not as the database’s full body.

Its job is to absorb new mutations cheaply and keep them ordered until they are ready to be flushed. Once that threshold is reached, we want the MemTable to stop growing, become immutable, and be serialized into a file that preserves the same sorted order on disk.

That file is the SSTable.

## SSTables are what make memory bounded

This is perhaps the most practical reason SSTables are the next milestone.

Without SSTables, the engine’s memory usage grows with total data size.

With SSTables, memory usage grows only with the size of the active MemTable and whatever supporting metadata we keep resident. Once the MemTable reaches its configured threshold, it can be frozen and flushed to disk. A new empty MemTable becomes active, and writes continue.

This changes the engine’s resource model completely. RAM becomes a buffer for recent mutation rather than the storage medium for the entire dataset. That is the transition from “durable in-memory KV” to “real LSM storage engine.”

## SSTables are also what make recovery cheap again

There is a second major benefit beyond memory.

Once MemTables are flushed to SSTables, the WAL no longer needs to represent the full history of the engine. It only needs to cover the newest in-flight state since the last flush. Older state has already been materialized into sorted files.

That means restart recovery becomes much cheaper. Instead of replaying the entire lifetime of the engine, startup only replays the active WAL. The older parts of the database are already on disk in queryable form.

This is one of the reasons the LSM design is so elegant. The WAL stays small because it only protects the newest mutable state. The SSTables hold the older immutable state. The division of responsibility is clean and operationally valuable.

## Why immutability matters so much

The fact that SSTables are immutable is not incidental. It is one of their most important properties.

If an on-disk sorted table were mutable, every update would become an in-place maintenance problem. We would have to worry about partial page rewrites, file-level synchronization, and corruption windows during structural changes. That would push us back toward the kinds of complexity the LSM design was trying to avoid.

Immutability lets the engine sidestep those problems. A flushed MemTable becomes a brand-new file. Reads can use it immediately because it will never change. Future maintenance is handled by writing newer files and later deleting obsolete ones during compaction.

This fits naturally with the WAL + MemTable foundation we already have. The MemTable handles mutation. The SSTable handles stable persistence. The boundary between them is the flush.

## Why sorted files, specifically

The system could have moved old data to disk in many possible layouts. The reason it chooses sorted files is that the rest of the LSM architecture depends on sortedness everywhere.

Sorted order makes point lookups efficient with binary search or block-index search.

Sorted order makes range scans natural.

Sorted order makes merging multiple sources possible in linear time rather than forcing repeated re-sorting.

Sorted order makes compaction conceptually simple: combine several sorted runs into fewer sorted runs.

In other words, the MemTable’s skip list and the SSTable’s on-disk order are not separate design choices. They are both expressions of the same system-wide invariant: the database state is organized as sorted runs.

## What changes once SSTables exist

Once the first SSTable exists, the engine’s model becomes richer.

Reads no longer consult only the MemTable. They consult the active MemTable first, because it is newest, and then fall through to older on-disk tables.

Deletes no longer matter only as an internal convention. Tombstones now actively prevent older on-disk values from becoming visible again.

Iteration becomes a merge problem rather than just a MemTable traversal problem, because the engine may need to combine several sorted sources.

And the write path becomes two-stage: WAL + MemTable for fresh writes, then MemTable-to-SSTable flush for persistence beyond RAM.

This is why SSTables are the real beginning of Phase B rather than just another file-format chapter. They turn the engine from a durable in-memory store into a multi-layer storage system.

## Why SSTables come before compaction

It is useful to note that SSTables themselves are only the first half of the next transition.

Once the engine can flush MemTables into SSTables, it solves bounded memory and shorter recovery. But multiple SSTables accumulate over time, and reads would eventually need to search too many files. That is why compaction follows.

Still, compaction depends on SSTables existing first. You cannot merge immutable sorted files until you have immutable sorted files. So SSTables are the right next milestone not only because they solve immediate problems, but also because they unlock the rest of the LSM architecture cleanly.

## What the foundation gives us going into SSTables

One of the best things about the work so far is that SSTables do not need to be invented on top of chaos. They are arriving on top of a foundation that already established the right semantics.

The `Engine` interface already tells us what upper layers expect.

The WAL already ensures that fresh writes are durable before they become visible.

The MemTable already maintains sorted state and correct tombstone behavior.

BasicKV already proved that the write path and recovery story work.

That means SSTables can focus on the next unsolved problem: how to preserve ordered state on disk efficiently and safely.

This is what good staged systems design looks like. Each milestone solves one class of problem and hands a stable foundation to the next milestone.

## Closing thought

The storage foundation we have now is real, but it is deliberately temporary in one crucial sense: it still relies on the MemTable as if memory could be the database.

SSTables are the step that corrects that illusion.

They give the engine a durable, sorted, immutable home for older state. They bound memory usage. They reduce recovery cost. They preserve the ordered worldview the MemTable already established. And they unlock the rest of the LSM tree: merge iteration, levels, and compaction.

BasicKV proved that the foundation is alive.

SSTables are how that foundation starts carrying real weight.
