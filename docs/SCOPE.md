# DucklingDB — Project Scope & Milestones

An educational distributed SQL database built from scratch, inspired by [CockroachDB](https://github.com/cockroachdb/cockroach). The goal is to deeply understand how a **scalable**, **strongly consistent**, **survivable** database works — by building one layer at a time.

---

## Table of Contents

- [Purpose](#purpose)
- [Scope Boundaries](#scope-boundaries)
- [Architecture Overview](#architecture-overview)
- [Technology Decisions](#technology-decisions)
- [Coding Conventions](#coding-conventions)
- [Milestones](#milestones)
  - [M1 — Storage Foundation](#m1--storage-foundation-lsm-tree--mvcc--hlc)
  - [M2 — Single-Node Transactions](#m2--single-node-transactions)
  - [M3 — Networking & Cluster Discovery](#m3--networking--cluster-discovery)
  - [M4 — Distributed Consistency](#m4--distributed-consistency-raft--ranges--leases)
  - [M5 — Distributed Transactions](#m5--distributed-transactions--concurrency)
  - [M6 — SQL Layer](#m6--sql-layer-stretch)
- [Gap Analysis (as of 2026-08-04)](#gap-analysis-as-of-2026-08-04)
- [Risks & Mitigations](#risks--mitigations)
- [References](#references)

---

## Purpose

### Why Build This?

CockroachDB is one of the most sophisticated distributed databases in existence, yet its architecture is remarkably clean — a layered stack where each concern is isolated. By rebuilding its core layers from scratch, we gain first-hand understanding of:

1. **How MVCC works** — why databases store multiple versions of data and how lock-free reads are possible
2. **How distributed consensus works** — why Raft exists, how leader election and log replication maintain consistency across nodes
3. **How distributed transactions work** — how write intents, timestamp caches, and conflict resolution provide ACID guarantees across machines
4. **How a SQL engine maps to KV storage** — how `SELECT * FROM users` becomes a key-value scan

### Who Is This For?

- **Primary audience**: The developer building it — this is a learning project
- **Secondary audience**: Anyone studying distributed systems who wants a readable, well-documented codebase to reference

### What This Is NOT

This is not a production database. It prioritizes **clarity over performance**, **correctness over optimization**, and **educational value over feature completeness**.

---

## Scope Boundaries

### In Scope

| Area | What We Build |
|------|--------------|
| **Storage Engine** | LSM Tree (Log-Structured Merge Tree) with MemTable, WAL, SSTables, and level-based compaction. Exposes `Get`, `Put`, `Delete`, `Scan`, `Batch` operations. |
| **MVCC** | Multi-version concurrency control with timestamped key encoding, point reads, range scans, deletion tombstones, write intents |
| **HLC** | Hybrid Logical Clock with physical + logical components, causality tracking, simulated clock skew |
| **Transactions** | Single-node ACID transactions with write intents, two-phase commit, timestamp cache, SI/SSI isolation, conflict resolution |
| **RPC** | gRPC-based inter-node communication with protobuf messages, batched requests/responses |
| **Gossip** | Peer-to-peer cluster discovery and metadata propagation (node capacities, store stats) |
| **Raft** | From-scratch Raft consensus (etcd/raft Ready-loop pattern) — leader election, log replication, fixed membership, single range covering entire keyspace |
| **Ranges** | Key-space partitioning into ~64MB ranges, two-level metadata (meta1/meta2), range splitting and merging (M5+) |
| **Range Leases** | Lease-based read serving, leaseholder-driven maintenance (M5+); M4 uses leader = leaseholder simplification |
| **Concurrency** | Latch manager (per-request key-span serialization) and lock table (per-transaction lock tracking) |
| **Distributed Txns** | Multi-range transactions with TxnCoordSender, transaction heartbeating, non-locking distributed commit, clock uncertainty window |
| **Node Liveness** | Heartbeat-based failure detection, dead node identification, range up-replication |
| **SQL (stretch)** | Minimal SQL parser (SELECT/INSERT/UPDATE/DELETE/CREATE TABLE), SQL-to-KV encoding, basic query execution |

### Out of Scope

| Area | Why |
|------|-----|
| **Full Pebble/RocksDB feature parity** | Advanced features like range deletions, table-level bloom policies, rate-limited compaction, and multi-level concurrent compaction are production optimizations beyond the learning goal. |
| **Full SQL compatibility** | PostgreSQL-complete SQL grammar, system tables, information_schema, user management — too broad for the learning goal. |
| **SQL optimizer (cost-based)** | Memo structures, transformation rules, statistics collection, Cascades/Volcano search — a project unto itself. |
| **Distributed SQL execution (DistSQL)** | Pushing query fragments to remote nodes — requires the full optimizer to be meaningful. |
| **Production hardening** | TLS certificate management, authentication, rate limiting, metrics/telemetry. |
| **Kubernetes deployment** | While the proposal mentions k8s simulation, we start with multi-process on localhost. K8s manifests can be added later. |
| **Column families** | Grouping multiple columns into a single KV value — an optimization, not core to understanding the architecture. |
| **Online schema changes** | Non-blocking `ALTER TABLE` — complex coordination that sits above our scope. |

---

## Architecture Overview

DucklingDB follows CockroachDB's layered architecture. Each layer depends only on the layer below it.

```
                    ┌─────────────────────────────────┐
                    │        SQL Client (pgwire)       │  ← M6
                    ├─────────────────────────────────┤
                    │  SQL Layer (parser → executor)   │  ← M6
                    ├─────────────────────────────────┤
                    │  Distributed KV (TxnCoordSender) │  ← M5
                    ├─────────────────────────────────┤
                    │  KV Server (Range + Raft + Lease) │  ← M4
                    ├─────────────────────────────────┤
                    │     Concurrency Manager           │  ← M5
                    │  (Latch Manager + Lock Table)     │
                    ├─────────────────────────────────┤
                    │  Transactions (Intents + TsCache) │  ← M2
                    ├─────────────────────────────────┤
                    │         MVCC Layer                │  ← M1
                    ├─────────────────────────────────┤
                    │     Storage Engine (LSM Tree)     │  ← M1
                    └─────────────────────────────────┘

        Cross-cutting: HLC (M1), gRPC (M3), Gossip (M3), Node Liveness (M4)
```

### Key Design Principle

Everything is a **single, monolithic sorted map** from key to value. SQL tables, indexes, metadata, transaction records, range descriptors — all are encoded as byte-string keys in one sorted map. This is the fundamental abstraction that makes the entire system composable.

---

## Technology Decisions

| Decision | Choice | Why |
|----------|--------|-----|
| **Language** | Go | Matches CockroachDB. Excellent concurrency (goroutines/channels), strong standard library, `etcd/raft` available natively. |
| **Consensus** | From-scratch Raft (etcd/raft Ready-loop pattern) | Reimplementing Raft from scratch using etcd/raft's Ready loop design — pure state machine, no I/O inside the core. Every state transition is visible and traceable. The etcd/raft API is the reference model; we own the implementation. |
| **RPC** | gRPC + Protocol Buffers | Industry standard for inter-service communication. Clean interface definitions. Works on localhost with different ports. |
| **Storage backend** | Custom LSM Tree (MemTable → WAL → SSTables → Compaction) | Mirrors how CockroachDB (Pebble/RocksDB) actually stores data. Building an LSM from scratch teaches write amplification, compaction strategies, and crash recovery — core database engineering skills. The `Engine` interface allows swapping implementations for testing. |
| **Serialization** | Protocol Buffers | Efficient binary encoding for Raft messages, KV requests/responses, and range descriptors. |
| **Testing** | Go's `testing` package + `testify` | Standard Go testing with assertion helpers. Table-driven tests for MVCC operations. |
| **Simulation mode** | Multi-process on localhost | Each "node" is a separate OS process listening on a different port (e.g., `localhost:26257`, `localhost:26258`, `localhost:26259`). Simpler than k8s for development; same architecture. |

---

## Coding Conventions

These apply to all DucklingDB code. See the full standards in `.opencode/context/core/standards/code-quality.md`.

- **Modular**: One responsibility per package. Clear exported interfaces.
- **Functional**: Pure functions where possible. Avoid global state. Pass dependencies explicitly.
- **Small**: Functions < 50 lines. Packages < 500 lines (split if larger).
- **Naming**: Go conventions — `MixedCaps` for exports, `mixedCaps` for unexported, `verbPhrase` for functions (`GetRange`, `ApplySnapshot`), `UPPER_SNAKE_CASE` for constants.
- **Errors**: Always return `error`. Never panic except for programmer bugs. Wrap errors with context (`fmt.Errorf("failed to acquire lease: %w", err)`).
- **Testing**: Every exported function has tests. Critical paths (MVCC, Raft integration, transactions) require 100% coverage. Use table-driven tests.
- **Comments**: Explain WHY, not WHAT. Every exported type/function gets a Go doc comment.

---

## Milestones

### M1 — Storage Foundation (LSM Tree + MVCC + HLC)

**Goal**: Build a durable, sorted key-value storage engine using an LSM Tree, layer MVCC on top for multi-versioned timestamped reads/writes, and provide a Hybrid Logical Clock for causality tracking.

**Why this first**: Everything above — transactions, Raft, ranges, SQL — operates on MVCC keys, which in turn depend on a sorted, durable storage engine. Building the LSM Tree from scratch teaches write amplification, compaction, and crash recovery — the physical reality beneath every database.

**Estimated effort**: 5-7 weeks

#### Features

| ID | Feature | Description | Package |
|----|---------|-------------|---------|
| **LSM Tree — Storage Engine** | | | |
| M1.1 | **Engine interface** | Abstract `Engine` interface with `Get`, `Put`, `Delete`, `Scan`, `NewBatch`, `NewIterator` operations. All upper layers depend on this interface, not on a concrete implementation. | `internal/storage` |
| M1.2 | **MemTable** | In-memory sorted buffer (skip list or red-black tree) that accepts all incoming writes. Supports point lookups and ordered iteration. When the MemTable reaches a size threshold (~4MB), it becomes immutable and a new active MemTable is created. | `internal/storage/lsm` |
| M1.3 | **Write-Ahead Log (WAL)** | Append-only log on disk. Every write is durably logged to the WAL *before* being applied to the MemTable. On crash recovery, replay the WAL to reconstruct the MemTable. Each WAL is paired with its MemTable and discarded after the MemTable is flushed to an SSTable. | `internal/storage/lsm` |
| M1.4 | **SSTable (Sorted String Table)** | Immutable, sorted, on-disk file format. Structure: data blocks (sorted key-value pairs), index block (maps key ranges to data block offsets), footer (points to the index block). Supports `Seek(key)` via binary search on the index block. | `internal/storage/lsm` |
| M1.5 | **SSTable writer** | Flushes an immutable MemTable to a new SSTable file on disk. Writes data blocks sequentially, builds the index block, writes the footer. | `internal/storage/lsm` |
| M1.6 | **SSTable reader** | Opens an SSTable file, reads the footer and index block into memory. Supports point lookups (`Get`) and range iteration (`Seek`, `Next`). | `internal/storage/lsm` |
| M1.7 | **Bloom filters** | Per-SSTable bloom filter stored in the file. On `Get`, check the bloom filter before reading data blocks — avoids disk reads for keys that definitely don't exist in the table. | `internal/storage/lsm` |
| M1.8 | **Level-based compaction** | SSTables are organized into levels (L0, L1, L2, ...). L0 receives flushed MemTables (may have overlapping key ranges). L1+ have non-overlapping key ranges. Compaction merges SSTables from level N into level N+1, discarding old versions and tombstones. | `internal/storage/lsm` |
| M1.9 | **Read path (merge iterator)** | A read queries: (1) active MemTable, (2) immutable MemTables, (3) L0 SSTables (all of them, since they overlap), (4) L1+ SSTables (binary search to find the right one per level). Results are merged using a priority queue, returning the most recent value per key. | `internal/storage/lsm` |
| M1.10 | **Write batch** | Atomic batch writes: group multiple Put/Delete operations into a single WAL entry and MemTable insertion. Either all operations apply or none do. | `internal/storage/lsm` |
| M1.11 | **Block compression** | Compress data blocks within SSTables using Snappy or a simple compression scheme. Reduces disk usage and I/O at the cost of CPU during read/write. | `internal/storage/lsm` |
| M1.12 | **Prefix key compression** | Within each data block, store the shared prefix of consecutive keys only once. Reduces on-disk key storage size significantly for keys with common prefixes (e.g., MVCC keys for the same row). | `internal/storage/lsm` |
| **MVCC — Multi-Version Concurrency Control** | | | |
| M1.13 | **MVCC key encoding** | Encode keys as `<raw_key><timestamp>` where timestamp is wall time (8 bytes) + logical time (4 bytes) in **descending** order so newest version sorts first after the metadata key. | `internal/storage/mvcc` |
| M1.14 | **MVCCMetadata** | Per-key metadata entry containing: latest timestamp, optional transaction pointer (for intents), value size. Stored at the unversioned key (timestamp = 0). | `internal/storage/mvcc` |
| M1.15 | **MVCCGet** | Read the most recent value for a key at or before a given timestamp. Skip over write intents from other transactions. | `internal/storage/mvcc` |
| M1.16 | **MVCCPut** | Write a new timestamped version of a key. If a transaction is provided, write as an **intent** (uncommitted). If the key already has an intent from a different transaction, trigger conflict. | `internal/storage/mvcc` |
| M1.17 | **MVCCScan** | Range scan `[start, end)` returning all key-value pairs as of a given timestamp. Foundation for SQL table scans. | `internal/storage/mvcc` |
| M1.18 | **MVCCDelete** | Write a deletion tombstone (a versioned entry with no value). Reads at timestamps after the tombstone return "not found". | `internal/storage/mvcc` |
| M1.19 | **MVCCResolveWriteIntent** | Commit or abort an intent: on commit, remove the intent flag and update the metadata; on abort, remove the intent entry entirely. | `internal/storage/mvcc` |
| M1.20 | **Inline values** | Support `timestamp=0` as a special case for non-versioned values. Used for transaction records, range descriptors, and system metadata. | `internal/storage/mvcc` |
| M1.21 | **MVCC garbage collection** | During LSM compaction, discard MVCC versions older than a configurable GC threshold. Keeps disk usage bounded as old versions accumulate. | `internal/storage/mvcc` |
| **HLC — Hybrid Logical Clock** | | | |
| M1.22 | **HLC implementation** | Hybrid Logical Clock with physical (wall clock) + logical (counter) components. Thread-safe. Methods: `Now()`, `Update(remoteTimestamp)`, `MaxOffset()`. | `internal/util/hlc` |
| M1.23 | **HLC causality rules** | On send: `ts = max(ts.physical, wallClock)`, increment logical. On receive: `ts = max(ts, msg_ts)`, increment logical. Guarantees all local data has timestamp < next HLC time. | `internal/util/hlc` |
| M1.24 | **Clock skew simulation** | Allow injecting artificial wall-clock offsets for testing distributed timestamp scenarios on a single machine. | `internal/util/hlc` |

#### Dependencies
- None — this is the foundation.

#### Verification
- [ ] **LSM basics**: Put 10,000 keys, close and reopen the engine, verify all keys are readable (crash recovery via WAL)
- [ ] **MemTable flush**: Write enough data to trigger a MemTable flush → verify an SSTable file is created on disk with correct contents
- [ ] **Compaction**: Fill L0 with overlapping SSTables → trigger compaction into L1 → verify L1 SSTables have non-overlapping key ranges and old versions are discarded
- [ ] **Bloom filter**: `Get` on a key that doesn't exist → bloom filter avoids reading data blocks (verify via read stats/counters)
- [ ] **MVCC versions**: Write 10 versions of a key, read at each timestamp, verify correct version returned
- [ ] **Write intents**: Write intents from two transactions to the same key, verify conflict detection
- [ ] **Deletion**: Delete a key, verify reads before deletion return the value and reads after return not-found
- [ ] **GC**: Write old versions, run compaction with a GC threshold → verify old versions are removed
- [ ] **HLC causality**: Exchange HLC timestamps between two simulated nodes, verify causality ordering holds
- [ ] `go test ./internal/storage/... ./internal/util/hlc/...` — all pass

---

### M2 — Single-Node Transactions

**Goal**: Full ACID transactions on a single node — begin, read, write (as intents), commit/abort, with correct conflict resolution between concurrent transactions.

**Why this second**: Transactions are the core user-facing correctness guarantee. Getting them right on a single node first avoids conflating transaction logic bugs with distributed systems bugs.

**Estimated effort**: 3-4 weeks

#### Features

| ID | Feature | Description | Package |
|----|---------|-------------|---------|
| M2.1 | **Transaction record** | Data structure with: `txnID` (UUID), candidate timestamp, commit timestamp, priority (random int), status (`PENDING` / `COMMITTED` / `ABORTED`), list of intent keys. Stored as an inline MVCC value. | `internal/kv/kvserver` |
| M2.2 | **Transaction lifecycle** | `Begin()` → assigns txnID + timestamp + priority. `Get(key)` / `Put(key, value)` → reads/writes within the transaction. `Commit()` → update record to COMMITTED, resolve intents. `Abort()` → update record to ABORTED, clean up intents. | `internal/kv/txncoord` |
| M2.3 | **Write intent protocol** | On `Put`: write an MVCC entry with `intent=true` + `txnID`. On `Commit`: resolve all intents by removing the intent flag (async). On `Abort`: delete all intent entries. | `internal/storage/mvcc` |
| M2.4 | **Timestamp cache** | Bounded in-memory cache mapping `[startKey, endKey)` → latest read timestamp. On every read, update the cache. On every write, check if the write timestamp is older than a cached read — if so, push the write timestamp forward. | `internal/kv/tscache` |
| M2.5 | **Conflict: reader vs. older intent (SI)** | Reader encounters a write intent with an older timestamp from an uncommitted SI transaction → push the writer's commit timestamp into the future so the reader doesn't have to wait. | `internal/kv/kvserver` |
| M2.6 | **Conflict: reader vs. older intent (SSI)** | Reader encounters an older intent from an SSI transaction → compare priorities. Higher-priority reader pushes the writer; lower-priority reader retries with `priority = max(random, writer.priority - 1)`. | `internal/kv/kvserver` |
| M2.7 | **Conflict: writer vs. uncommitted intent** | Writer encounters another transaction's intent → lower-priority conflicting txn is aborted. Equal or higher priority → current txn retries after randomized backoff. | `internal/kv/kvserver` |
| M2.8 | **Conflict: writer vs. newer committed value** | Writer encounters a committed value at a newer timestamp → transaction restarts with timestamp moved forward to the committed value's timestamp. | `internal/kv/kvserver` |
| M2.9 | **Conflict: writer vs. timestamp cache** | Write's candidate timestamp is older than a cached read timestamp for the same key → push write timestamp forward. For SSI, this forces a transaction restart. For SI, the pushed timestamp is acceptable. | `internal/kv/kvserver` |
| M2.10 | **Conflict: reader vs. near-future intent** | Reader encounters an intent with a timestamp within the uncertainty window `[t, t+maxOffset]` → transaction restarts with a future timestamp and the conflicting node is marked "certain" (no more uncertainty restarts for that node). | `internal/kv/txncoord` |
| M2.11 | **SI isolation level** | Snapshot Isolation: the transaction's commit timestamp may be pushed forward during execution. Commits succeed as long as intents are resolved. Write skew anomalies are possible. | `internal/kv/txncoord` |
| M2.12 | **SSI isolation level** | Serializable Snapshot Isolation (default): if the commit timestamp is pushed beyond the candidate timestamp, the transaction must restart. No anomalies. | `internal/kv/txncoord` |
| M2.13 | **Transaction restart** | On restart: reuse the same `txnID`, update priority and/or timestamp based on conflict data, re-execute all operations. Stale intents from the prior run are cleaned up during re-execution. | `internal/kv/txncoord` |
| M2.14 | **Transaction abort** | On abort (by another transaction): the aborted transaction cannot reuse its intents. The next attempt runs as a new transaction with a new `txnID`. | `internal/kv/txncoord` |

> **As built (2026-12-29).** The first version ran on one node's engine, in `internal/kv/txn`. It was replaced when transactions became replicated (M5), and differs from the table in these ways:
>
> - **M2.6**: a reader pushes the writer's timestamp whatever their priorities and isolation levels. It first waits up to 100 ms for the writer to finish. Making a reader restart gains nothing, since the push costs the writer only a refresh.
> - **M2.8, M2.9, M2.12**: a transaction whose timestamp has to move first checks whether anything it read has changed in between ("refresh"), and restarts only if so. Restarting unconditionally livelocked: a transaction's own read pushed its own write, and in the old test 0 or 1 of 30 transactions ever committed.
> - **M2.13**: every attempt is a new transaction with a new ID. It keeps its priority, raised.

#### Dependencies
- **M1** — all of it. Transactions operate on top of MVCC + HLC.

#### Verification
- [x] Two concurrent transactions write to the same key — one commits, the other correctly restarts or aborts (`TestConcurrentIncrementsAreAllCounted`, `TestWriterWaitsForLockAndIsWokenByCommit`)
- [x] SSI transaction whose commit timestamp was pushed → restarts if a read is no longer valid (`TestPhantomPreventsCommit`, `TestWriteSkew`)
- [x] SI transaction whose commit timestamp was pushed → correctly commits (write skew is allowed) (`TestWriteSkew`)
- [x] Reader pushing a writer's timestamp → writer sees the push at commit time (`TestReaderIsNotHeldUpByRunningWriter`)
- [x] 100 random transactions, 50 at a time, on a shared key set → no serializability violations (`TestHistoryIsSerializable`)
- [x] `go test ./internal/kv/...` — all pass

---

### M3 — Networking & Cluster Discovery

**Goal**: Multiple DucklingDB processes on localhost can find each other, exchange metadata, and send/receive KV operations over the network.

**Why this third**: Before we can replicate data (M4) or coordinate distributed transactions (M5), nodes need to talk to each other. The RPC and gossip layers are the communication backbone.

**Estimated effort**: 2-3 weeks

#### Features

| ID | Feature | Description | Package |
|----|---------|-------------|---------|
| M3.1 | **Protobuf message definitions** | Define all message types in `.proto` files: KV request/response (Get, Put, Delete, Scan), Raft messages (from etcd/raft), range descriptors, node descriptors, transaction records. | `internal/roachpb` |
| M3.2 | **gRPC server** | Each node exposes a gRPC server on its configured port. Accepts batched KV requests (`BatchRequest` → `BatchResponse`). | `internal/rpc` |
| M3.3 | **gRPC client** | Connection pool to peer nodes. Handles dial, reconnection, and request routing. Each node maintains persistent connections to known peers. | `internal/rpc` |
| M3.4 | **Batch request/response** | A single RPC call carries multiple KV operations (Get, Put, Scan, etc.) in one batch. Reduces round trips. Responses are returned in the same order. | `internal/roachpb` |
| M3.5 | **Node identity** | Each node gets a unique `NodeID` (assigned at first boot via an ID generator stored in the KV map). The node descriptor includes: NodeID, address (host:port), store capacity, locality info. | `internal/server` |
| M3.6 | **Gossip protocol — peer selection** | Each node maintains up to N gossip peers, selected to maximize fanout (prefer peers whose own peer sets have minimal overlap with ours). Peer sets are exchanged on each gossip round. | `internal/gossip` |
| M3.7 | **Gossip protocol — info exchange** | Topics: store capacity, node liveness, range stats. Each item has a sequence number. Nodes track the highest sequence number seen from each peer and only transmit deltas. | `internal/gossip` |
| M3.8 | **Node liveness** | Each node periodically heartbeats a liveness record (epoch + expiration) into the KV store. If a node's liveness expires (default: 5 minutes), it is considered dead. Other nodes detect this via gossip. | `internal/kv/kvserver/liveness` |
| M3.9 | **Bootstrap and join** | A new node can join the cluster by specifying one or more seed addresses. On first contact, it receives the gossip state and learns about all other nodes. | `internal/server` |
| M3.10 | **Clock offset tracking** | During RPC heartbeats, nodes exchange HLC timestamps. Each node tracks the measured clock offset to every peer. If offset exceeds `maxOffset`, the node logs a warning (in production CRDB, it self-terminates). | `internal/rpc` |

#### Dependencies
- **M1** — node liveness records are stored as inline MVCC values in the KV store.
- **M2** — not strictly required, but the node ID generator uses a simple transaction.

#### Verification
- [ ] Start 3 nodes on localhost — within 5 seconds, each node knows about the other two (via gossip)
- [ ] Send a `BatchRequest` with Get+Put from node A to node B — get correct response
- [ ] Kill node C — within the liveness interval, nodes A and B mark C as dead
- [ ] Restart node C — it re-joins the cluster via seed address and receives current gossip state
- [ ] `go test ./internal/rpc/... ./internal/gossip/... ./internal/kv/kvserver/liveness/...` — all pass

---

### M4 — Distributed Consistency (Raft)

**Goal**: Every write is replicated across all nodes using a from-scratch Raft consensus implementation modeled after the etcd/raft Ready-loop pattern. A committed write is durable on a quorum before the client receives a response. The entire keyspace is one single Raft group with fixed membership. The Raft leader handles all reads and writes (leader = leaseholder, no separate lease mechanism).

**Why this fourth**: This is where the database becomes *distributed*. Raft is the correctness backbone — without it, nodes can diverge. Building Raft from scratch exposes every state transition: leader election, log replication, commit index advancement, and persistence.

**Estimated effort**: 4-5 weeks

**Constraints (simplified for learning):**
- Single range covering the entire keyspace (no range splits in M4)
- Fixed cluster membership defined at startup (no dynamic add/remove)
- No snapshots — new nodes must join before any writes occur
- Leader = leaseholder (no epoch-based lease mechanism)

#### Features

| ID | Feature | Description | Package |
|----|---------|-------------|---------|
| M4.1 | **Raft state machine** | Pure `RawNode` struct: Follower/Candidate/Leader state transitions, randomized election timeout, heartbeat timeout. Driven by `Tick()` and `Step(msg)`. No goroutines, no I/O — just state transitions and message generation. | `internal/raft` |
| M4.2 | **Raft log** | `RaftLog` managing in-memory unstable entries and a `LogStorage` interface for persisted entries. Tracks `committed` and `applied` indices. Methods: `append`, `entries(lo,hi)`, `maybeCommit`, `nextEntries`. | `internal/raft` |
| M4.3 | **Ready loop pattern** | `Ready` struct produced after each `Tick`/`Step`: `HardState` to persist, `Entries` to persist, `Messages` to send, `CommittedEntries` to apply. Caller persists before sending, applies after persisting, calls `Advance` to signal completion. | `internal/raft` |
| M4.4 | **Log storage** | `LSMLogStorage` persists log entries at `\x00raft/log/<index>` and HardState at `\x00raft/hardstate` in the LSM engine. Implements `LogStorage` interface: `Entries`, `Term`, `LastIndex`, `FirstIndex`, `AppendEntries`, `SaveHardState`. | `internal/raft` |
| M4.5 | **Raft message transport** | New `RaftService { Step(RaftMessage) }` gRPC service. Replica sends outbound messages asynchronously via existing `rpc.Context`. Incoming `Step` calls are forwarded to the Replica's `stepc` channel. | `internal/proto`, `internal/kv/kvserver` |
| M4.6 | **Replica / Ready loop** | `Replica` owns `RawNode` + `LSMLogStorage`. Runs the Ready loop in a goroutine: persist HardState → persist Entries → send Messages → apply CommittedEntries → Advance. Exposes `Propose(data)` for client writes and `Step(msg)` for inbound Raft messages. | `internal/kv/kvserver` |
| M4.7 | **Apply layer** | Committed `Entry.Data` is a serialized `BatchRequest`. `applyEntry` deserializes and executes it against the local MVCC engine using `clock.Now()`. No-op entries (empty data, produced on election) are skipped. | `internal/kv/kvserver` |
| M4.8 | **Write path through Raft** | Client write → `Replica.Propose(encodedBatch)` → Raft replication → quorum commit → applied on all replicas → response to client. Replaces the current direct-MVCC write path. | `internal/kv/kvserver` |
| M4.9 | **Leader-only reads** | Non-leaders return an error with the leader's node ID. The caller retries against the leader's address (learned via gossip). | `internal/kv/kvserver` |
| M4.10 | **Fixed membership startup** | `NodeConfig.Peers []string` lists all cluster addresses. On boot, node waits for all peers in gossip, maps addresses to NodeIDs, constructs `RawNode` with the full peer list. | `internal/server` |

#### Dependencies
- **M1** — log entries and HardState stored in LSM engine; applied entries write to MVCC.
- **M3** — Raft messages travel over gRPC; peer NodeIDs discovered via gossip.

#### Verification
- [x] Start 3 nodes → they agree on a leader — `TestPeersClusterElectsLeader`
- [x] Write through one node, read it back through another — `TestFollowerRejectsReadWithLeaderAddress`, `TestLeaderFailoverKeepsAcknowledgedWrites`
- [x] Kill the leader → new leader elected → writes resume without data loss — `TestLeaderFailoverKeepsAcknowledgedWrites`, `TestClusterSurvivesKillingEveryNode`
- [x] Restart killed node → it catches up and keeps its identity — `TestNodeKeepsIdentityAcrossSnapshotAndRestart`
- [x] Write 100 keys → all 3 engines hold identical replicated state, byte for byte — `TestHundredKeysConvergeByteForByte`
- [x] `go test ./internal/raft/... ./internal/kv/kvserver/...` — all pass

---

### M5 — Distributed Transactions & Concurrency

**Goal**: Transactions that span multiple ranges (potentially on different nodes) with full ACID guarantees. Concurrent requests within a range are correctly serialized.

**Why this fifth**: With ranges replicated and consistent (M4), we can now build cross-range transactions. This is where DucklingDB becomes a real distributed transactional database.

**Estimated effort**: 4-5 weeks

#### Features

| ID | Feature | Description | Package |
|----|---------|-------------|---------|
| M5.1 | **TxnCoordSender** | The gateway node for a transaction becomes its coordinator. It assigns the initial timestamp and priority, tracks all written keys, manages heartbeating, and handles commit/abort. Writes are sent directly to all involved ranges in parallel (not buffered). | `internal/kv/txncoord` |
| M5.2 | **Transaction heartbeating** | The coordinator periodically heartbeats the transaction record to signal liveness. If the heartbeat lapses, conflicting transactions may abort the stale transaction. | `internal/kv/txncoord` |
| M5.3 | **Non-locking distributed commit** | (1) Write intents to all ranges in parallel — no 2PC prepare phase. (2) Commit the transaction record on the "anchor range" (the range of the first write). (3) Asynchronously resolve all intents. The transaction is fully committed once the record is committed — intent resolution is best-effort. | `internal/kv/txncoord` |
| M5.4 | **Cross-range read routing** | A transaction reading keys from multiple ranges sends requests to each range's leaseholder in parallel. Results are assembled by the coordinator. | `internal/kv/txncoord` |
| M5.5 | **Clock uncertainty window** | A transaction at timestamp `t` uses `t + maxOffset` as a maximum timestamp bound. Reads of data with timestamps in `[t, t + maxOffset]` trigger uncertainty restarts. After restarting due to node N, mark N as "certain" — no further uncertainty restarts for reads from N. | `internal/kv/txncoord` |
| M5.6 | **Latch manager** | Per-range, per-request concurrency control. Before evaluating a command, acquire a latch over the command's key span. Latches prevent two concurrent requests from evaluating on overlapping keys simultaneously. Released after evaluation. | `internal/kv/kvserver/concurrency` |
| M5.7 | **Lock table** | Per-range structure tracking longer-lived locks held by in-progress transactions. When a request encounters a lock held by another transaction, it enters a wait queue. Uses an interval data structure for efficient key-range overlap queries. | `internal/kv/kvserver/concurrency` |
| M5.8 | **Intent resolution** | When a reader/writer encounters a write intent: (a) if owning txn is committed → resolve by removing intent flag; (b) if owning txn is aborted → remove the intent entirely; (c) if txn is in-progress → apply conflict resolution rules from M2. | `internal/kv/kvserver/concurrency` |
| M5.9 | **Async intent resolution** | After a transaction commits, a background goroutine resolves all intents. This is best-effort — if the coordinator crashes, intents are resolved lazily when encountered by future readers/writers. | `internal/kv/txncoord` |
| M5.10 | **Rebalancer (basic)** | Background goroutine that monitors store stats via gossip. When a store's replica count or disk usage is significantly above the cluster mean, it moves replicas to underloaded stores. | `internal/kv/kvserver/allocator` |

#### Dependencies
- **M2** — single-node transaction logic (conflict resolution, SI/SSI) is reused.
- **M3** — cross-node RPCs for sending intents and committing transaction records.
- **M4** — ranges, leases, and Raft. Multi-range transactions route through leaseholders.

#### Verification
- [ ] Bank transfer test: debit account A (range 1, node 1), credit account B (range 2, node 2) — atomic. Crash mid-transfer → either both succeed or neither does.
- [ ] 50 concurrent cross-range transactions on overlapping keys → no serializability violations
- [x] Transaction coordinator crashes after commit but before intent resolution → intents are resolved lazily by subsequent readers (`TestIntentsOfCommittedTransactionAreResolvedByReaders`)
- [x] Two transactions with overlapping key spans are correctly serialized by the latch manager (no data races)
- [x] Lock table correctly queues a waiting transaction and wakes it when the blocking transaction commits
- [x] `go test ./internal/kv/txncoord/... ./internal/kv/kvserver/concurrency/...` — all pass

The first two need ranges. Until then `TestTransfersKeepTheirSumWhileLeadersGoDown` does the same on a single range: clients of all three nodes, one leader after another stopped.

---

### M6 — SQL Layer (Stretch)

**Goal**: Accept SQL text over a PostgreSQL-compatible wire protocol, parse it, map it to KV operations, and execute it.

**Why this is a stretch goal**: The SQL layer sits entirely above the distributed KV store. It is large in scope but architecturally independent — the KV store is fully functional without it. Include this milestone only if time and interest allow.

**Estimated effort**: 6-8 weeks

#### Features

| ID | Feature | Description | Package |
|----|---------|-------------|---------|
| M6.1 | **SQL lexer/scanner** | Tokenize SQL input into tokens (keywords, identifiers, literals, operators). | `internal/sql/scanner` |
| M6.2 | **SQL parser** | Parse tokens into an AST. Supported grammar: `SELECT ... FROM ... WHERE ... ORDER BY ... LIMIT`, `INSERT INTO ... VALUES`, `UPDATE ... SET ... WHERE`, `DELETE FROM ... WHERE`, `CREATE TABLE`, `DROP TABLE`, `BEGIN / COMMIT / ROLLBACK`. | `internal/sql/parser` |
| M6.3 | **AST types** | Define AST node types for each statement and expression: `SelectStmt`, `InsertStmt`, `CreateTableStmt`, `BinaryExpr`, `ColumnRef`, `Literal`, etc. | `internal/sql/sem/tree` |
| M6.4 | **Semantic analysis** | Name resolution (bind table/column names to schema objects), type checking (validate operand types), constant folding (`1+1` → `2`). | `internal/sql/sem` |
| M6.5 | **Schema storage** | Store schema metadata in system key ranges: database name → ID, table name → ID, column definitions. All stored as inline MVCC values. | `internal/sql/catalog` |
| M6.6 | **SQL-to-KV encoding** | Row encoding: key = `/<tableID>/<primaryKeyValue>/<columnFamilyID>`, value = encoded column data. Index encoding: key = `/<tableID>/<indexID>/<indexedColumnValue>`, value = primary key reference. | `internal/sql/rowenc` |
| M6.7 | **Plan nodes (iterator model)** | Each plan node is a row generator. Implement: `TableScan`, `Filter`, `Projection`, `Sort`, `Limit`, `HashJoin`, `HashAggregate`. The top-level executor pulls rows from the root node. | `internal/sql/exec` |
| M6.8 | **Expression evaluator** | Evaluate: column references, literals, arithmetic (`+`, `-`, `*`, `/`), comparisons (`=`, `<`, `>`, `<=`, `>=`, `<>`, `IS NULL`), logical operators (`AND`, `OR`, `NOT`). | `internal/sql/sem/eval` |
| M6.9 | **DDL execution** | `CREATE TABLE` → write schema records + allocate table ID. `DROP TABLE` → delete schema + data key range. | `internal/sql/exec` |
| M6.10 | **pgwire protocol (basic)** | Accept connections using the PostgreSQL wire protocol. Support simple query mode (text SQL in, row results out). Enough for `psql` to connect and run queries. | `internal/sql/pgwire` |

> **As built (2026-12-29).** M6.1–3 come from the `postgresql-parser` dependency instead of the packages named above. Plan nodes also cover `DISTINCT`, `HAVING` and outer joins. There are no secondary indexes, hence no index encoding, and a row is one key-value pair without column families. What is missing is an error, never ignored; the README lists it.

#### Dependencies
- **M1–M5** — the entire KV stack must be functional. SQL translates to KV operations.

#### Verification
- [x] `CREATE TABLE users (id INT PRIMARY KEY, name TEXT, email TEXT)` → correct schema records in KV store
- [x] `INSERT INTO users VALUES (1, 'Alice', 'alice@example.com')` → correct KV pairs written
- [x] `SELECT * FROM users WHERE id = 1` → returns the inserted row
- [x] `SELECT name FROM users WHERE id > 0 ORDER BY name LIMIT 10` → correct filtered, sorted, limited result
- [x] `BEGIN; INSERT ...; INSERT ...; COMMIT;` → both inserts are atomic
- [x] Connect with `psql` → run queries → get results
- [x] `go test ./internal/sql/...` — all pass

All of them are part of the tests in `internal/sql/pgwire`. The expected results of the queries in its `testdata` were produced by PostgreSQL 17, except where the two are meant to differ.

---

## Gap Analysis (as of 2026-09-05)

> **Historical.** M4 has since been closed: G1 and G7–G17 are fixed. For what remains, see [M5_M6_ROADMAP.md](M5_M6_ROADMAP.md).

A snapshot of what stands between the current code and a "complete cluster" per this scope. Re-audited on 2026-09-05 against commit `d268ed9` by reading code and running the suite, not by re-reading the previous pass. The 2026-08-04 entries are preserved below where still accurate and corrected where they were wrong.

**Current position**: M1–M3 complete. **M4 is open, and further from closed than the 2026-08-04 note implied.** That note said "M4 core is ahead of plan … snapshots + log compaction are implemented". The mechanism does exist (`internal/raft/storage.go:70`, `internal/kv/kvserver/replica.go:235`), but two things it did not say matter more:

1. **The test suite is red.** `go test ./... -count=1` exits **1**. `TestSnapshotE2ELaggingFollowerRecovers` (`internal/kv/kvserver/snapshot_e2e_test.go:123`) fails ~50% of runs without `-v` and **6/6 with `-v`** — a timing-sensitive flake, not a one-off.
2. **Snapshots have no production trigger.** `CreateSnapshot` (`replica.go:268`) has **no non-test caller**. In a real run the Raft log grows without bound and is never compacted.

**M4's own verification checklist (above, "M4 → Verification") is 0/6 satisfied by automated evidence.** Notably the first item asserts a `[raft] became leader` log line that **does not exist in the source** — the only `[raft]` logs are `node.go:189/192/203`. An acceptance criterion pinned to a non-existent log line cannot pass; this is a defect in the checklist, not just in the code.

### Missing for a complete cluster

| # | Gap | Milestone | Evidence in code (verified 2026-09-05) |
|---|-----|-----------|------------------|
| G1 | **Leader-only reads + request routing** (M4.9) | M4 | **Still open, and the 2026-08-04 description understated it.** Reads: `internal/sql/executor/executor.go:44` states outright "Reads (SELECT) always use the local engine"; `executor.go:220,229` call `MVCCGet`/`MVCCScan` on the local engine with no leader check. Writes: the `Batch` gRPC endpoint at `internal/server/node.go:341` calls `s.batch.Batch(...)` directly, **bypassing Raft entirely** — so this is not only a stale-read gap, it is an unreplicated-write gap. The only leader checks are `node.go:360` (SQL path) and `replica.go:94`, and **neither returns a routable address**, so no caller can actually redirect |
| G2 | **Dynamic membership (ConfChange)** | beyond M4 per this scope; required for a survivable cluster | Still open. Zero matches for `ConfChange`/`AddNode`/`RemoveNode` in the tree. **Correction to the 2026-08-04 entry**, which said "the catch-up mechanism for a joining node is ready, only the join path is missing": (a) snapshot delivery is the flaky path above, so it is not "ready"; (b) `raft.Entry` (`internal/raft/message.go:51`) carries only `Term, Index, Data` — there is **no entry type field**, and neither does the `RaftEntry` proto (`internal/proto/raft.proto`). A ConfChange is not representable today. `applyEntry` (`replica.go:291`) assumes every non-empty entry is a `BatchRequest` |
| G3 | **Ranges: descriptors, meta1/meta2, splits/merges, leases** | M5+ per Scope Boundaries; see scope note below | Still open and accurately described. Zero `RangeDescriptor`/`RangeID` code; the keyspace is one Raft group. One forward-looking hook exists: `RaftMessage.range_id` is defined in `internal/proto/raft.proto` but **is never read or written by any Go code**. (The `meta1`/`meta2` grep hits in `internal/storage/lsm/metadata.go:14` are LSM manifest slots — unrelated to range metadata) |
| G4 | **Distributed transactions: TxnCoordSender, heartbeating, latch manager, lock table** | M5 | **Closed 2026-12-29** for a single range. What spans ranges (M5.3 anchor range, M5.4) waits for G3 |
| G5 | **Up-replication + rebalancer** (M5.10) | M5 | Still open, accurate. Liveness detects a dead node (`internal/kv/kvserver/liveness/`), nothing re-replicates |
| G6 | **SQL completeness + pgwire** (M6) | M6 | **Closed 2026-12-29** |

### New gaps found in the 2026-09-05 pass

These were not in the 2026-08-04 list and are all M4-blocking.

| # | Gap | Evidence in code |
|---|-----|------------------|
| G7 | **No PreVote / CheckQuorum — a rejoining node disrupts the cluster** | Zero matches for `PreVote`/`CheckQuorum` in the tree. A partitioned node campaigns on every election timeout, inflating its term (`internal/raft/raft.go:195`). On heal its `MsgVote` at the higher term forces the sitting leader to step down (`raft.go:247-251`), `becomeFollower` nils `nextIndex` (`raft.go:184-185`), and whichever node wins the re-election resets `nextIndex` (`raft.go:212`). **This is the root cause of the G-flake in `TestSnapshotE2ELaggingFollowerRecovers`**: if the re-election winner is not the node that compacted its log, it serves the lagging follower plain entries, the follower catches up without ever installing a snapshot, and the assertion at `snapshot_e2e_test.go:223` fails |
| G8 | **The gRPC Raft transport has zero test coverage** | `sendRaftMessages` (`node.go:230`) and `raftServiceServer` (`node.go:164`) are referenced by **no test**. Every Raft test uses an in-process fake transport (`replica_test.go:18`, `snapshot_e2e_test.go:22`). Worse, **no server-level test starts a Raft-enabled node at all** — `integration_test.go` and `server_test.go` contain zero references to `Peers`/`raft`/`replica`, so `startRaftReplica()` (`node.go:185`) never fires and `n.replica` stays nil. The M3↔M4 seam has never been executed in a test |
| G9 | **Green tests encode the pre-Raft behaviour** | `server_test.go:156` (`TestBatchRPCPutAndGet`), `server_test.go:193` (`TestCrossNodeBatchRPC`) and `integration_test.go:78` (`TestBatchRequestAcrossNodes`) all assert that a `Batch` RPC Put succeeds — via the `node.go:341` path that never touches Raft. These tests **pass today and will have to change** when M4.8 is finished; they are currently evidence *against* replication, not for it |
| G10 | **Raft persistence failures are logged and then ignored** | In `handleReady`, a failed `SaveHardState` (`replica.go:155`) and a failed `AppendEntries` (`replica.go:177`) only `log.Printf` — execution continues to send messages and apply entries. A disk error therefore lets the replica acknowledge state it never persisted |
| G11 | **Proposal↔index matching is positional and leaks across leadership changes** | `handleReady` binds pending proposals to log indices by FIFO position over `rd.Entries` (`replica.go:181-189`). Nothing clears `pendingProps`/`pending` when leadership is lost (`becomeFollower` has no replica-side counterpart), so a stale queued proposal can be bound to an unrelated replicated entry's index, and `pending` map entries leak |
| G12 | **A leader with no snapshot silently strands a lagging follower** | `sendAppend` returns with no action when the follower is below `firstIndex` and `storage.Snapshot()` is empty (`raft.go:144-148`). Since nothing creates snapshots in production (see above), a follower that falls behind a compacted log can never catch up and no error surfaces |
| G13 | **`DATA RACE`: the LSM iterator has no concurrency contract** | `go test -race ./internal/raft/... ./internal/kv/kvserver/...` exits **1** with **6** `WARNING: DATA RACE`. `NewIterator()` (`lsm.go:178-184`) takes `RLock`, binds the **live** memtable, releases the lock, then every `Seek`/`Next` runs unsynchronized against `Put`/`Delete` mutating the same skiplist (`lsm.go:106,163`). Confirmed trace: `memtable.go:129 insertNode` ← `lsm.go:115 Put` ← `raft/storage.go:181 AppendEntries` ← `replica.go:177 handleReady`, racing a concurrent iterator read. On flush, `lsm.go:228` also swaps `e.mem` and can close SSTable readers an in-flight iterator still holds. **This is an M1 defect that only became reachable at M4** — M1/M2 were effectively single-goroutine — which is why a milestone-scoped gap table did not surface it |
| G14 | **Raft safety: heartbeat advances a follower's commit index with no log-match check** | `bcastHeartbeat` sends `Commit: rn.log.committed` to *every* peer unconditionally (`raft.go:115-119`), with no per-peer `matchIndex` clamp; the receiver does `commitTo(min64(m.Commit, rn.log.lastIndex()))` (`raft.go:365`) with no log-match check. etcd/raft sends `min(pr.Match, committed)` precisely to prevent this. Failure: follower F partitioned holding uncommitted term-3 entries to index 12; leader L (term 5) has `committed=10`; F's `lastIndex()` is 12 so F commits to 10 — but those entries are the stale ones L is about to overwrite. **F applies the wrong entries.** No test reaches this |
| G15 | **Apply errors are swallowed, so replicas diverge silently** | `applyEntry` logs and drops apply errors (`replica.go:296-302`), and `Advance` (`raft.go:491`) advances `applied` regardless. A deterministic apply failure on one replica leaves it permanently divergent with no error to any caller |
| G16 | **Snapshots have a silent 4 MiB ceiling** | `internal/rpc/server.go:21` and `context.go:18` set no `MaxRecvMsgSize`/`MaxCallRecvMsgSize`, so gRPC's 4 MiB default applies. A snapshot is the whole engine serialized in memory (`snapshot.go:37`). Past 4 MiB `MsgSnap` fails — and the error is discarded entirely at `node.go:253` (`_, _ = client.Step(...)`), producing a silent permanent follower stall |
| G17 | **A ~10s startup window writes unreplicated data** | `startRaftReplica` waits up to 10 seconds for peer IDs in a goroutine (`node.go:186-206`). Until it returns, `getReplica()` is nil and `ExecSQL` falls through to `executor.New(...)` (`node.go:374`) — direct engine writes. A client connecting in the first seconds of a 3-node cluster writes unreplicated data that the Raft log then overwrites. Related: `node.go:180` creates the replica only when `len(n.peerAddrs) > 0`, so single-node runs have no Raft at all |

### Correction to this document

`SCOPE.md`'s M4.7 description (line 304) says committed entries are applied "using `clock.Now()`". The code instead uses the **replicated header timestamp** (`batch.go:45`), which is the correct behaviour — applying with local wall-clock time would make replicas diverge. **The doc is wrong in the code's favour**; recorded here so nobody "fixes" the code to match the doc.

### Documentation gap

The second-brain book (`swe-second-brain/Side Projects/ducklingdb/`, Parts 0–VIII) stops at the KV layer. There is no part covering the SQL layer — catalog, SQL-to-KV row encoding, execution — even though `internal/sql/{catalog,executor}` already implements the basics. Planned fix: write **Part IX — SQL Layer** during the review pass.

**Added 2026-09-05 — the M4 capstone blog now contradicts the code.** `docs/blog/31-raft-m4-capstone.md` exists and reads as if M4 were finished. Two of its claims are false as of `d268ed9`:

- Line 109 states "DucklingDB's M4 has no snapshot mechanism" and "`storage.FirstIndex()` always returns 1". Both were true when written and are now wrong — `internal/raft/storage.go:70-82` returns `snap.Index + 1`, and the snapshot path exists.
- The blog's framing ("what M4 deliberately left out") presents snapshots as a *choice*, while the current state is a half-landed feature: mechanism present, no production trigger, flaky test.

There is also **no `docs/M4_*_ROADMAP.md`** to match `M1_FOUNDATION_ROADMAP.md` / `M2_TRANSACTIONS_ROADMAP.md` / `M3_NETWORKING_ROADMAP.md`. M4 was built without the step-by-step doc the other milestones have — which is a plausible contributing cause of the gaps above going unnoticed. Fix: `docs/M4_CONSENSUS_ROADMAP.md`.

### Scope note — what "closing M4" means

Recorded 2026-09-05 because two definitions of M4 are now in play and they differ materially.

**This document's M4** (see the M4 constraints above) deliberately *excludes* dynamic membership ("Fixed cluster membership defined at startup"), range splits ("Single range covering the entire keyspace") and any lease mechanism ("Leader = leaseholder"). Under this definition, ConfChange and Ranges+leases are **not** M4 work, and the Scope Boundaries table above places Ranges and Range Leases at **M5+**.

Any plan that treats "close M4" as including ConfChange and Ranges+leases is therefore **expanding** this milestone, not completing it. That is a legitimate choice, but it should be made explicitly rather than by drift, because the two readings differ by several weeks of work. `docs/M4_CONSENSUS_ROADMAP.md` sequences this as: close *this document's* M4 first (Phase A), then take the expansion as clearly-labelled follow-on work (Phase B).

### Stretch (beyond this scope, ranked by learning value)

1. **ConfChange + up-replication** — completes the survivability story (kill a node → add a fresh one → cluster self-heals); pairs with the already-implemented snapshots (G2 + G5)
2. **Follower reads / closed timestamps** — the classic consistency-vs-latency trade-off
3. **Simple `EXPLAIN`** — forces a real (if minimal) planning stage

---

## Risks & Mitigations

| Risk | Impact | Likelihood | Mitigation |
|------|--------|------------|------------|
| **LSM Tree correctness** | Lost writes, corrupted reads after crash | High | WAL replay must be tested exhaustively — simulate crashes mid-flush, mid-compaction. Use checksums in SSTables and WAL entries. Write a stress test that kills the process at random points and verifies data integrity on restart. |
| **Compaction complexity** | Write amplification, stale data accumulation, or data loss during merge | High | Start with a simple level-based compaction (L0 → L1 only). Add deeper levels once the basic flow is proven. Log compaction decisions for debugging. |
| **Raft implementation correctness** | Incorrectly applied Raft entries → data corruption or split-brain | High | Build a deterministic test harness for the pure RawNode state machine (no I/O, inject messages manually). Test leader election under quorum loss, log divergence after leader failure, and term bumps from stale messages before connecting to real MVCC. |
| **Transaction conflict resolution bugs** | Silent serializability violations | High | Build a linearizability / serializability checker (like Jepsen's `knossos`). Run randomized concurrent transaction workloads and verify the history. |
| **Scope creep into SQL** | SQL layer consumes all time, core distributed layers stay incomplete | Medium | SQL is explicitly a stretch goal (M6). M1–M5 are the priority. A working distributed KV store with correct transactions is the success criterion — SQL is a bonus. |
| **Clock uncertainty edge cases** | Incorrect reads under simulated clock skew | Medium | Write targeted tests with injected clock offsets. Verify that uncertainty restarts happen exactly when they should and that the "certain node" optimization prevents cascading restarts. |
| **Range split/merge during active transactions** | Transactions see inconsistent range boundaries | Medium | Implement range splits as Raft commands (atomic). Active transactions that hit a split are retried with updated range metadata from the range cache. Test with concurrent splits + transactions. |
| **Single-developer velocity** | 7+ months of work | Certain | Milestones are designed to be independently valuable. Even completing only M1+M2 produces a useful educational artifact (a single-node MVCC transactional KV store with a real storage engine). |

---

## References

- [CockroachDB Design Document](https://github.com/cockroachdb/cockroach/blob/master/docs/design.md) — the primary reference for all architectural decisions
- [CockroachDB Architecture Docs](https://www.cockroachlabs.com/docs/stable/architecture/overview.html) — more approachable high-level overview
- [Raft Consensus Paper](https://raft.github.io/raft.pdf) — "In Search of an Understandable Consensus Algorithm"
- [HLC Paper](http://www.cse.buffalo.edu/tech-reports/2014-04.pdf) — Hybrid Logical Clocks
- [Cahill SSI Thesis](https://ses.library.usyd.edu.au/bitstream/handle/2123/5353/michael-cahill-2009-thesis.pdf) — Serializable Snapshot Isolation
- [etcd/raft Go Library](https://github.com/etcd-io/raft) — the reference design for our from-scratch Raft (Ready loop pattern)
- `docs/proposal.md` — DucklingDB's original CockroachDB property analysis
- `docs/roadmap.md` — DucklingDB's original 16-phase implementation roadmap
