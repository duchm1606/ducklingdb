# 🪳 Building a CockroachDB-Inspired Database from Scratch: A Detailed Roadmap

This roadmap follows CockroachDB's actual layered architecture — from the lowest-level storage engine up to the SQL interface. Each phase produces a working artifact you can test before moving on.

---

## Architecture Overview

Before starting, understand the layers you'll be building:

```mermaid
graph TD
    "Client (SQL/pgwire)" --> "SQL Layer (Parser → Optimizer → Executor)"
    "SQL Layer (Parser → Optimizer → Executor)" --> "Distributed KV Client (TxnCoordSender)"
    "Distributed KV Client (TxnCoordSender)" --> "KV Server (Range + Raft + Lease)"
    "KV Server (Range + Raft + Lease)" --> "MVCC Layer"
    "MVCC Layer" --> "Storage Engine (Pebble/RocksDB-like)"
    "Node RPC / Gossip" --> "KV Server (Range + Raft + Lease)"
    "Node RPC / Gossip" --> "Distributed KV Client (TxnCoordSender)"
```

CockroachDB is described as "a distributed SQL database" whose primary goals are scalability, strong consistency, and survivability. [1](#0-0)

The architecture is explicitly layered: SQL → KV API → Physical Node → Store → Range. [2](#0-1)

---

## Phase 1: Storage Engine (The Foundation)

**Goal:** A durable, sorted key-value store on disk.

### 1.1 — Design the Engine Interface

Start by defining an abstract interface for your storage backend. CockroachDB defines a `SimpleMVCCIterator` and `Engine` interface that all storage backends must implement, supporting point keys and range keys. [3](#0-2)

Your interface should include at minimum:

- `Get(key)` → value
- `Put(key, value)`
- `Delete(key)`
- `Scan(start, end)` → iterator
- `NewBatch()` → atomic write batch

### 1.2 — Implement an In-Memory Engine First

Before building a disk-based engine, build an in-memory sorted map implementation. CockroachDB itself uses an `InMem` implementation for testing. [4](#0-3)

### 1.3 — Build an LSM-Tree Storage Engine (or use RocksDB/Pebble)

CockroachDB uses Pebble (a Go fork of RocksDB) as its storage backend. You have two options:

- **Option A (Easier):** Wrap an existing library like LevelDB, RocksDB, or Pebble.
- **Option B (Educational):** Build a minimal LSM Tree with:
  - MemTable (sorted in-memory buffer)
  - WAL (Write-Ahead Log) for crash recovery
  - SSTables (sorted string tables on disk)
  - Compaction strategy (level-based)

**Key concepts to implement:**

- `Seek(key)` iterator (ceil-based)
- Block compression
- Bloom filters per SSTable
- Prefix compression for keys

The design doc notes that keys use a specific MVCC key encoding so that bloom filters can be leveraged efficiently. [5](#0-4)

---

## Phase 2: MVCC — Multi-Version Concurrency Control

**Goal:** Store multiple timestamped versions of each key, enabling lock-free reads.

### 2.1 — Key Encoding

Each MVCC key is encoded as `<raw_key><timestamp>`. The timestamp is encoded in **decreasing** big-endian order (8 bytes wall time + 4 bytes logical time), so the most recent version sorts directly after the metadata key. [6](#0-5)

The sort order looks like this:

````
keyA (metadata)
keyA @ timestamp_N   (newest)
keyA @ timestamp_N-1
...
keyA @ timestamp_0   (oldest)
keyB (metadata)
``` [7](#0-6)

### 2.2 — MVCCMetadata

Each key has an `MVCCMetadata` entry that contains:
- The most recent timestamp
- An optional `Transaction` message (if the value is a transactional "intent")
- Size information for stat counters [8](#0-7)

### 2.3 — Core MVCC Operations

Implement these operations in `mvcc.go` (mirroring CockroachDB's `pkg/storage/mvcc.go`):
- `MVCCGet(key, timestamp)` → returns the most recent value at or before `timestamp`
- `MVCCPut(key, timestamp, value, txn?)` → writes a new version; if `txn` is set, writes an **intent**
- `MVCCScan(start, end, timestamp)` → scans a key range as of a timestamp
- `MVCCDelete(key, timestamp)` → writes a deletion tombstone
- `MVCCResolveWriteIntent(key, txn, status)` → upgrades or removes an intent

### 2.4 — Non-Versioned Inline Values

Support `timestamp=0` as a special case for non-versioned values (used for transaction records, stats, etc.). [9](#0-8)

**Deliverable:** A test suite that writes multiple versions of keys, reads them at different timestamps, and verifies old versions remain accessible.

---

## Phase 3: Hybrid Logical Clock (HLC)

**Goal:** Provide causally consistent timestamps across distributed nodes without requiring perfectly synchronized clocks.

### 3.1 — HLC Structure

An HLC timestamp has two components:
- **Physical component:** Wall clock time (nanoseconds)
- **Logical component:** A counter for events within the same wall clock tick

CockroachDB's `Clock` struct tracks `lastPhysicalTime` atomically to detect clock jumps, and a `maxOffset` to bound clock skew between nodes. [10](#0-9)

### 3.2 — HLC Rules

Implement these rules from the [HLC paper](http://www.cse.buffalo.edu/tech-reports/2014-04.pdf):
1. When sending an event: `ts = max(ts.physical, wallClock) + logical_increment`
2. When receiving an event with timestamp `msg_ts`: `ts = max(ts, msg_ts)`, increment logical
3. All data read/written on a node is at a timestamp `< next HLC time` [11](#0-10)

**Deliverable:** A clock that, when messages are exchanged between two simulated nodes, maintains causality invariants.

---

## Phase 4: Single-Node Transactions

**Goal:** Implement ACID transactions on a single node using MVCC + HLC.

### 4.1 — Transaction Record

A transaction has:
- A unique `txnID` (UUID)
- A candidate timestamp (chosen at start = current HLC time)
- A priority (random, for conflict resolution)
- A status: `PENDING` → `COMMITTED` | `ABORTED`
- A list of write intents (keys written) [12](#0-11)

### 4.2 — Two-Phase Transaction Execution

**Phase 1 (Write Intents):** Write MVCC values marked as "intent" with the transaction ID attached. These are visible to conflicting readers.

**Phase 2 (Commit/Abort):** Update the transaction record to `COMMITTED` or `ABORTED`. On commit, resolve all write intents by removing the "intent" flag. Control returns to client immediately after the record update — intent resolution can be async. [13](#0-12)

### 4.3 — Timestamp Cache

Implement a bounded, in-memory `TimestampCache` that records the maximum timestamp at which key ranges were **read**. This is used to prevent writes from going "under" past reads.

The `tscache` package defines a `Cache` interface with `Add(start, end, ts, txnID)` and `GetMax(start, end)`. [14](#0-13)

### 4.4 — Conflict Resolution

Implement the six conflict scenarios:

| Situation | Action |
|---|---|
| Reader encounters write intent with newer timestamp (far future) | No conflict — proceed |
| Reader encounters write intent with slightly newer timestamp | Restart with future timestamp (uncertainty window) |
| Reader encounters older write intent (SI) | Push writer's commit timestamp into future |
| Reader encounters older write intent (SSI) | Compare priorities; higher priority reader pushes writer |
| Writer encounters uncommitted write intent | Abort lower-priority conflicting transaction |
| Writer encounters more recently read key | Restart with new timestamp | [15](#0-14)

### 4.5 — Isolation Levels: SI vs SSI

- **SI (Snapshot Isolation):** Allows the transaction's candidate timestamp to increase during execution. Simpler.
- **SSI (Serializable Snapshot Isolation):** The candidate timestamp must not change; if it needs to increase at commit time, the transaction must restart. This is the default. [16](#0-15)

**Deliverable:** A test that runs concurrent transactions, verifies serializability, and correctly handles transaction restarts.

---

## Phase 5: RPC Layer & Inter-Node Communication

**Goal:** Nodes can send and receive structured messages over the network.

### 5.1 — Define Your RPC Protocol

CockroachDB uses **gRPC** with **Protocol Buffers** for all inter-node communication. Each node exports two RPC APIs: one for external clients and one for internal node-to-node communication. Both accept **batches** of requests/responses. [17](#0-16)

**Implement:**
- Define your message types (key-value operations, raft messages) in Protobuf
- A gRPC server + client per node
- Batch request/response model
- TLS support

CockroachDB's RPC layer (`pkg/rpc`) handles heartbeating, connection management, clock offset tracking, and TLS.

### 5.2 — Node Identity

Each node gets a unique ID. CockroachDB assigns node IDs via a global ID generator stored in the KV map itself. [18](#0-17)

**Deliverable:** Two nodes that can send/receive KV operations over the network.

---

## Phase 6: Gossip Protocol

**Goal:** Nodes discover each other and share cluster metadata without a central coordinator.

### 6.1 — Gossip Design

CockroachDB's gossip protocol has two main components:

**Peer Selection:** Each node maintains up to N peers, selected to maximize fanout (prefer peers with less overlapping knowledge). Peers are exchanged on each gossip round.

**Gossip Selection:** Topics include: store capacity, load characteristics, range statistics, and network topology. Each topic propagates a set of minimum and maximum values. Each node augments this with its own view, sharing only the "interesting" items. [19](#0-18)

### 6.2 — What to Gossip

- Store free capacity and load (drives node allocation decisions)
- Node liveness (is this node alive?)
- Cluster topology (datacenter, rack info)

### 6.3 — Delta-based Gossip

Each gossip item gets a sequence number. Nodes track the highest sequence number seen from each peer and only transmit deltas (new items). [20](#0-19)

**Deliverable:** A 3-node cluster where each node knows about the others within a few seconds of startup.

---

## Phase 7: Raft Consensus & Range Replication

**Goal:** Replicate data across multiple nodes with strong consistency.

### 7.1 — Understand the Raft Algorithm

Read the [Raft paper](https://raft.github.io/raft.pdf). Key concepts:
- Leader election with randomized timeouts
- Log replication (leader → followers)
- Log commitment (majority quorum)
- Snapshotting for log compaction
- Membership changes (one at a time)

CockroachDB's `pkg/raft` is forked from etcd's Raft library and extended. [21](#0-20)

### 7.2 — Raft State Machine Loop

The core Raft loop reads from a `Ready()` channel and must:
1. Persist `HardState`, `Entries`, and `Snapshot` to stable storage
2. Send all messages to their destination nodes
3. Apply committed entries to the state machine
4. Call `Advance()` to signal readiness for next batch [22](#0-21)

### 7.3 — Raft Storage Interface

You must implement a `Storage` interface for Raft that persists the log. The interface includes `Entries()`, `Term()`, `LastIndex()`, `FirstIndex()`, and `Snapshot()`. [23](#0-22)

### 7.4 — CockroachDB Raft Optimizations

Once basic Raft works, consider:
- **Coalesced heartbeats:** Instead of one heartbeat per range (potentially millions), coalesce into per-node heartbeats
- **Async storage writes:** Use `AsynchronousStorageWrites` to decouple log append from apply for better throughput [24](#0-23) [25](#0-24)

**Deliverable:** A 3-replica setup where writes require quorum, a leader crash triggers re-election, and the new leader has all committed data.

---

## Phase 8: Ranges and Range Metadata

**Goal:** Partition the key space into ranges; each range is an independent Raft group.

### 8.1 — Key Space Design

CockroachDB implements "a single, monolithic sorted map" from key to value. The entire key space is divided into contiguous segments called **ranges**. [26](#0-25)

**Key types to support:**
- **System keys** (sorted before user data): Global keys, Store-local keys, Range-local keys, Range ID-local keys
- **Table data keys** (user data encoded from SQL) [27](#0-26)

### 8.2 — Two-Level Range Metadata

To support petabytes of data, range metadata uses two levels of indirection:
- **meta1** keys: Stored in Range 0, one per meta2 range — address the meta2 tier
- **meta2** keys: One per data range — address actual user ranges

Finding a key requires at most 3 lookups: meta1 → meta2 → actual key. [28](#0-27)

### 8.3 — Range Leases

A **Range Lease** designates one replica as the **leaseholder** for a time period. The leaseholder:
- Serves authoritative reads locally (without going through Raft)
- Handles range maintenance (splits, merges, rebalancing)
- Updates the timestamp cache for reads

A lease is acquired by committing a special Raft log entry. Lease validity is tied to the node's liveness epoch. [29](#0-28)

### 8.4 — Command Execution Flow

```mermaid
graph TD
    "Client Request" --> "Node receives request"
    "Node receives request" --> "Find Range by key"
    "Find Range by key" --> "Does this replica hold the lease?"
    "Does this replica hold the lease?" -- "No" --> "Redirect to leaseholder"
    "Does this replica hold the lease?" -- "Yes" --> "Acquire latches (concurrency control)"
    "Acquire latches (concurrency control)" --> "Is it a consistent read?"
    "Is it a consistent read?" -- "Yes" --> "Execute locally on leaseholder"
    "Is it a consistent read?" -- "No (write)" --> "Propose to Raft log"
    "Propose to Raft log" --> "Quorum commits entry"
    "Quorum commits entry" --> "Apply to state machine"
    "Apply to state machine" --> "Return response"
``` [30](#0-29)

### 8.5 — Range Splitting and Merging

- **Split:** When a range exceeds a size threshold (~64MB), the leaseholder computes a split key and proposes a split through Raft. Two new ranges are created.
- **Merge:** When a range falls below the minimum threshold for both size and load, it merges with a neighbor. [31](#0-30)

**Deliverable:** A cluster where writing enough data automatically triggers range splits, and each range has its own Raft group.

---

## Phase 9: Concurrency Manager

**Goal:** Sequence incoming requests to prevent conflicts within a single range.

### 9.1 — Latch Manager

A **latch** is a short-lived acquisition that protects a key span for the duration of a single request evaluation. Latches prevent two concurrent requests from evaluating on the same keys simultaneously.

CockroachDB's `latchManager` is part of the `concurrency.Manager`. [32](#0-31)

### 9.2 — Lock Table

A **lock table** tracks longer-lived locks held by in-progress transactions. Unlike latches, locks outlive individual requests — they persist for the lifetime of the transaction.

When a request encounters a lock held by another transaction, it queues in a wait queue. CockroachDB uses an interval B-tree (`keylocks_interval_btree.go`) to efficiently manage overlapping key-range locks. [33](#0-32)

### 9.3 — Intent Resolution

Write intents (MVCC-level exclusive locks) are stored in the key space itself. When readers or writers encounter them:
- If the owning transaction is committed → resolve by removing the "intent" flag
- If the owning transaction is aborted → resolve by removing the intent entirely
- If the transaction is still in-progress → use conflict resolution rules (Phase 4.4)

**Deliverable:** Two concurrent transactions that conflict are correctly serialized; one waits, one proceeds.

---

## Phase 10: Distributed Transactions

**Goal:** Transactions that span multiple ranges/nodes with full ACID guarantees.

### 10.1 — Transaction Coordinator (TxnCoordSender)

The gateway node that starts a transaction becomes its **coordinator**. It:
- Assigns the initial timestamp and priority
- Tracks all written keys (for intent cleanup)
- Manages transaction heartbeating (to signal liveness)
- Handles commit and abort

Unlike Spanner, CockroachDB sends writes **directly** to all involved ranges (not buffered), allowing fast failure detection. [34](#0-33)

### 10.2 — Transaction Heartbeating

A transaction periodically heartbeats its transaction record to maintain liveness. Transactions with stale heartbeats can be aborted by conflicting transactions. [35](#0-34)

### 10.3 — Distributed Commit Protocol

CockroachDB uses a **non-locking distributed commit**:
1. Write intents to all ranges in parallel (no 2PC prepare phase needed)
2. Commit the transaction record on one range (the "anchor range")
3. Asynchronously upgrade all intents to committed values

This is correct because the transaction is considered committed as soon as the record is committed, not when all intents are resolved. [36](#0-35)

### 10.4 — Clock Uncertainty Window

For distributed reads, a transaction at timestamp `t` uses `t+ε` as a maximum timestamp bound (where `ε` is max clock offset). Reads of data with timestamps in `[t, t+ε]` cause uncertainty restarts. [37](#0-36)

**Deliverable:** A bank transfer (debit from A, credit to B on a different node) that is atomic — if the process crashes mid-transfer, either both succeed or neither does.

---

## Phase 11: Node Allocation & Rebalancing

**Goal:** Automatically place and rebalance replicas for fault tolerance and even load.

### 11.1 — Replication Factor

Each range is configured with a replication factor (default: 3). This means `N = 2F + 1` replicas can tolerate `F` failures. [38](#0-37)

### 11.2 — Store Allocation

When a new replica needs to be placed, use gossip data about node capacities. Prefer nodes with:
- Most free disk space
- Fewest existing replicas
- Correct zone constraints (datacenter, rack) [39](#0-38)

### 11.3 — Rebalancing Triggers

Monitor and trigger rebalancing when:
- A store's replica count is significantly above the cluster mean
- A store's disk usage is significantly above the cluster mean
- A node has been unavailable for > 5 minutes (dead node → upreplicate from remaining replicas) [40](#0-39)

---

## Phase 12: SQL Parser

**Goal:** Accept SQL text and produce an AST.

### 12.1 — Lexer + Scanner

Build a lexical analyzer that tokenizes SQL input. CockroachDB's SQL parser uses a hand-written scanner (`pkg/sql/scanner/`) that feeds into a YACC-generated parser (`sql.y`). [41](#0-40)

For simplicity, you can start with a parser combinator library instead of YACC.

### 12.2 — Grammar & AST

Define grammar rules for the SQL subset you want to support (start minimal):
- `SELECT ... FROM ... WHERE ... ORDER BY ... LIMIT`
- `INSERT INTO ... VALUES ...`
- `UPDATE ... SET ... WHERE ...`
- `DELETE FROM ... WHERE ...`
- `CREATE TABLE ...`
- `BEGIN / COMMIT / ROLLBACK`

Each statement maps to an AST node type. CockroachDB defines its AST in `pkg/sql/sem/tree/`.

### 12.3 — Semantic Analysis

After parsing:
- **Name resolution**: Bind table/column names to schema objects
- **Type checking**: Validate that operand types match
- **Constant folding**: Evaluate constant expressions like `1+1` → `2`
- **Type inference**: Automatically determine expression types [42](#0-41)

**Deliverable:** A parser that correctly produces ASTs for your SQL subset, with helpful error messages for syntax errors.

---

## Phase 13: Schema Management & SQL-to-KV Encoding

**Goal:** Map SQL tables/rows to keys in your KV store.

### 13.1 — Schema Storage

Store schema metadata in special system key ranges. CockroachDB maps:
- Database names → integer IDs
- Table names → integer IDs
- Column names → integer IDs [43](#0-42)

### 13.2 — Row Encoding

Each SQL table row is encoded as one or more KV pairs:

````

Key: /<tableID>/<primaryKeyValue>/<columnFamilyID>
Value: <encoded column value>

```

For secondary indexes:
```

Key: /<tableID>/<indexID>/<indexedColumnValue>
Value: <primary key>

````[44](#0-43)

### 13.3 — Column Families

Group columns into "column families" to store multiple columns per KV value, reducing the number of KV pairs per row.

### 13.4 — DDL Operations

Implement:
- `CREATE TABLE` → write schema records
- `DROP TABLE` → delete schema + data
- `ALTER TABLE ADD COLUMN` → schema change (online, non-blocking in CockroachDB)
- `CREATE INDEX` → backfill index data

**Deliverable:** You can `CREATE TABLE`, `INSERT` rows, and verify the correct KV pairs are written to your storage engine.

---

## Phase 14: SQL Execution Engine (Basic)

**Goal:** Execute SQL queries against your KV store.

### 14.1 — Plan Nodes (Iterator Model)

CockroachDB uses a **generator/iterator** model where each plan node is a generator of rows. The top-level planner pulls rows from the root node. [45](#0-44)

Implement these core operators:
- **TableScan:** Iterates KV pairs for a table, decodes rows
- **IndexScan:** Uses a secondary index
- **Filter:** Evaluates a predicate on each row
- **Projection:** Selects a subset of columns
- **Sort:** Buffers all rows and sorts them
- **Limit:** Stops after N rows
- **HashJoin:** Build a hash table from the smaller side, probe with larger side
- **HashAggregate:** Groups rows and computes aggregates (SUM, COUNT, etc.)

### 14.2 — Expression Evaluation

Build an expression evaluator for:
- Column references
- Literal constants
- Arithmetic operators (`+`, `-`, `*`, `/`)
- Comparison operators (`=`, `<`, `>`, `<=`, `>=`, `<>`, `IS NULL`)
- Logical operators (`AND`, `OR`, `NOT`)
- Built-in functions (`COALESCE`, `CAST`, etc.)

**Deliverable:** `SELECT * FROM t WHERE x > 5 ORDER BY y LIMIT 10` works end-to-end.

---

## Phase 15: SQL Optimizer (Cost-Based)

**Goal:** Choose the lowest-cost execution plan for each query.

CockroachDB's optimizer is described as a cost-based system that enumerates equivalent query plans and chooses the one with the lowest estimated cost. [46](#0-45)

### 15.1 — Statistics Collection

Collect per-table/per-column statistics:
- Row count
- Cardinality (distinct values)
- Null count
- Histograms (for range predicates)

Statistics power selectivity estimation, which powers cost estimation. [47](#0-46)

### 15.2 — Memo Data Structure

A **Memo** compactly stores a forest of equivalent query plans. Each **group** holds logically equivalent expressions. This avoids recomputing costs for shared sub-expressions. [48](#0-47)

### 15.3 — Transformation Rules

Implement key optimization rules:
- **Predicate pushdown:** Move filters as close to the scan as possible
- **Join commutativity:** Try both `A JOIN B` and `B JOIN A`
- **Join associativity:** Reorder multi-table joins
- **Index scan selection:** Replace full table scans with index scans when beneficial
- **Join elimination:** Remove unnecessary joins when result columns don't depend on joined table [49](#0-48)

### 15.4 — Cost Model

Estimate execution cost by modeling:
- Disk I/O (proportional to rows scanned)
- CPU (proportional to expressions evaluated)
- Network (for distributed queries)
- Memory (for sorts and hash tables)

Use statistics to estimate row counts through the plan. [50](#0-49)

### 15.5 — Search Strategy (Cascades/Volcano Style)

Optimize bottom-up: cost children before parents. Use **branch and bound pruning** to skip sub-trees that already exceed the current best cost. [51](#0-50)

---

## Phase 16: Distributed SQL Execution

**Goal:** Push query computation to nodes that hold the data.

CockroachDB's DistSQL sends execution fragments to remote nodes to avoid shipping all data to the gateway. [52](#0-51)

### 16.1 — Logical Plan

A logical plan is a DAG of **aggregators** (operators), each consuming and producing streams of rows. Key aggregator types: `TABLE READER`, `JOIN

### Citations

**File:** docs/design.md (L10-16)
```markdown
CockroachDB is a distributed SQL database. The primary design goals
are **scalability**, **strong consistency** and **survivability**
(hence the name). CockroachDB aims to tolerate disk, machine, rack, and
even **datacenter failures** with minimal latency disruption and **no
manual intervention**. CockroachDB nodes are symmetric; a design goal is
**homogeneous deployment** (one binary) with minimal configuration and
no required external dependencies.
````

**File:** docs/design.md (L22-34)

```markdown
necessary and returns results to the client. CockroachDB implements a
**single, monolithic sorted map** from key to value where both keys
and values are byte strings.

The KV map is logically composed of smaller segments of the keyspace called
ranges. Each range is backed by data stored in a local KV storage engine (we
use [RocksDB](http://rocksdb.org/), a variant of
[LevelDB](https://github.com/google/leveldb)). Range data is replicated to a
configurable number of additional CockroachDB nodes. Ranges are merged and
split to maintain a target size, by default `64M`. The relatively small size
facilitates quick repair and rebalancing to address node failures, new capacity
and even read/write load. However, the size must be balanced against the
pressure on the system from having more ranges to manage.
```

**File:** docs/design.md (L54-56)

```markdown
- logical mutations which affect multiple ranges employ distributed
  transactions for ACID semantics. CockroachDB uses an efficient
  **non-locking distributed commit** protocol.
```

**File:** docs/design.md (L89-101)

```markdown
# Architecture

CockroachDB implements a layered architecture. The highest level of
abstraction is the SQL layer (currently unspecified in this document).
It depends directly on the [_SQL layer_](#sql),
which provides familiar relational concepts
such as schemas, tables, columns, and indexes. The SQL layer
in turn depends on the [distributed key value store](#key-value-api),
which handles the details of range addressing to provide the abstraction
of a single, monolithic key value store. The distributed KV store
communicates with any number of physical cockroach nodes. Each node
contains one or more stores, one per physical device.
```

**File:** docs/design.md (L111-118)

```markdown
Each physical node exports two RPC-based key value APIs: one for
external clients and one for internal clients (exposing sensitive
operational features). Both services accept batches of requests and
return batches of responses. Nodes are symmetric in capabilities and
exported interfaces; each has the same binary and may assume any
role.
```

**File:** docs/design.md (L129-129)

```markdown
Up to `F` failures can be tolerated, where the total number of replicas `N = 2F + 1` (e.g. with 3x replication, one failure can be tolerated; with 5x replication, two failures, and so on).
```

**File:** docs/design.md (L133-166)

```markdown
Cockroach keys are arbitrary byte arrays. Keys come in two flavors:
system keys and table data keys. System keys are used by Cockroach for
internal data structures and metadata. Table data keys contain SQL
table data (as well as index data). System and table data keys are
prefixed in such a way that all system keys sort before any table data
keys.

System keys come in several subtypes:

- **Global** keys store cluster-wide data such as the "meta1" and
  "meta2" keys as well as various other system-wide keys such as the
  node and store ID allocators.
- **Store local** keys are used for unreplicated store metadata
  (e.g. the `StoreIdent` structure). "Unreplicated" indicates that
  these values are not replicated across multiple stores because the
  data they hold is tied to the lifetime of the store they are
  present on.
- **Range local** keys store range metadata that is associated with a
  global key. Range local keys have a special prefix followed by a
  global key and a special suffix. For example, transaction records
  are range local keys which look like:
  `\x01k<global-key>txn-<txnID>`.
- **Replicated Range ID local** keys store range metadata that is
  present on all of the replicas for a range. These keys are updated
  via Raft operations. Examples include the range lease state and
  abort span entries.
- **Unreplicated Range ID local** keys store range metadata that is
  local to a replica. The primary examples of such keys are the Raft
  state and Raft log.

Table data keys are used to store all SQL data. Table data keys
contain internal structure as described in the section on [mapping
data between the SQL model and
KV](#data-mapping-between-the-sql-model-and-kv).
```

**File:** docs/design.md (L183-210)

```markdown
Cockroach provides distributed transactions without locks. Cockroach
transactions support two isolation levels:

- snapshot isolation (SI) and
- _serializable_ snapshot isolation (SSI).

_SI_ is simple to implement, highly performant, and correct for all but a
handful of anomalous conditions (e.g. write skew). _SSI_ requires just a touch
more complexity, is still highly performant (less so with contention), and has
no anomalous conditions. Cockroach’s SSI implementation is based on ideas from
the literature and some possibly novel insights.

SSI is the default level, with SI provided for application developers
who are certain enough of their need for performance and the absence of
write skew conditions to consciously elect to use it. In a lightly
contended system, our implementation of SSI is just as performant as SI,
requiring no locking or additional writes. With contention, our
implementation of SSI still requires no locking, but will end up
aborting more transactions. Cockroach’s SI and SSI implementations
prevent starvation scenarios even for arbitrarily long transactions.

See the [Cahill paper](https://ses.library.usyd.edu.au/bitstream/handle/2123/5353/michael-cahill-2009-thesis.pdf)
for one possible implementation of SSI. This is another [great paper](http://cs.yale.edu/homes/thomson/publications/calvin-sigmod12.pdf).
For a discussion of SSI implemented by preventing read-write conflicts
(in contrast to detecting them, called write-snapshot isolation), see
the [Yabandeh paper](https://courses.cs.washington.edu/courses/cse444/10sp/544M/READING-LIST/fekete-sigmod2008.pdf),
which is the source of much inspiration for Cockroach’s SSI.
```

**File:** docs/design.md (L236-259)

```markdown
**Hybrid Logical Clock**

Each cockroach node maintains a hybrid logical clock (HLC) as discussed
in the [Hybrid Logical Clock paper](http://www.cse.buffalo.edu/tech-reports/2014-04.pdf).
HLC time uses timestamps which are composed of a physical component (thought of
as and always close to local wall time) and a logical component (used to
distinguish between events with the same physical component). It allows us to
track causality for related events similar to vector clocks, but with less
overhead. In practice, it works much like other logical clocks: When events
are received by a node, it informs the local HLC about the timestamp supplied
with the event by the sender, and when events are sent a timestamp generated by
the local HLC is attached.

For a more in depth description of HLC please read the paper. Our
implementation is [here](https://github.com/cockroachdb/cockroach/blob/master/pkg/util/hlc/hlc.go).

Cockroach picks a Timestamp for a transaction using HLC time. Throughout this
document, _timestamp_ always refers to the HLC time which is a singleton
on each node. The HLC is updated by every read/write event on the node, and
the HLC time >= wall time. A read/write timestamp received in a cockroach request
from another node is not only used to version the operation, but also updates
the HLC on the node. This is useful in guaranteeing that all data read/written
on a node is at a timestamp < next HLC time.
```

**File:** docs/design.md (L262-299)

```markdown
Transactions are executed in two phases:

1. Start the transaction by selecting a range which is likely to be
   heavily involved in the transaction and writing a new transaction
   record to a reserved area of that range with state "PENDING". In
   parallel write an "intent" value for each datum being written as part
   of the transaction. These are normal MVCC values, with the addition of
   a special flag (i.e. “intent”) indicating that the value may be
   committed after the transaction itself commits. In addition,
   the transaction id (unique and chosen at txn start time by client)
   is stored with intent values. The txn id is used to refer to the
   transaction record when there are conflicts and to make
   tie-breaking decisions on ordering between identical timestamps.
   Each node returns the timestamp used for the write (which is the
   original candidate timestamp in the absence of read/write conflicts);
   the client selects the maximum from amongst all write timestamps as the
   final commit timestamp.

2. Commit the transaction by updating its transaction record. The value
   of the commit entry contains the candidate timestamp (increased as
   necessary to accommodate any latest read timestamps). Note that the
   transaction is considered fully committed at this point and control
   may be returned to the client.

   In the case of an SI transaction, a commit timestamp which was
   increased to accommodate concurrent readers is perfectly
   acceptable and the commit may continue. For SSI transactions,
   however, a gap between candidate and commit timestamps
   necessitates transaction restart (note: restart is different than
   abort--see below).

   After the transaction is committed, all written intents are upgraded
   in parallel by removing the “intent” flag. The transaction is
   considered fully committed before this step and does not wait for
   it to return control to the transaction coordinator.

In the absence of conflicts, this is the end. Nothing else is necessary
to ensure the correctness of the system.
```

**File:** docs/design.md (L345-402)

```markdown
There are several scenarios in which transactions interact:

- **Reader encounters write intent or value with newer timestamp far
  enough in the future**: This is not a conflict. The reader is free
  to proceed; after all, it will be reading an older version of the
  value and so does not conflict. Recall that the write intent may
  be committed with a later timestamp than its candidate; it will
  never commit with an earlier one.

- **Reader encounters write intent or value with newer timestamp in the
  near future:** In this case, we have to be careful. The newer
  intent may, in absolute terms, have happened in our read's past if
  the clock of the writer is ahead of the node serving the values.
  In that case, we would need to take this value into account, but
  we just don't know. Hence the transaction restarts, using instead
  a future timestamp (but remembering a maximum timestamp used to
  limit the uncertainty window to the maximum clock offset). In fact,
  this is optimized further; see the details under "choosing a time
  stamp" below.

- **Reader encounters write intent with older timestamp**: the reader
  must follow the intent’s transaction id to the transaction record.
  If the transaction has already been committed, then the reader can
  just read the value. If the write transaction has not yet been
  committed, then the reader has two options. If the write conflict
  is from an SI transaction, the reader can _push that transaction's
  commit timestamp into the future_ (and consequently not have to
  read it). This is simple to do: the reader just updates the
  transaction’s commit timestamp to indicate that when/if the
  transaction does commit, it should use a timestamp _at least_ as
  high. However, if the write conflict is from an SSI transaction,
  the reader must compare priorities. If the reader has the higher priority,
  it pushes the transaction’s commit timestamp (that
  transaction will then notice its timestamp has been pushed, and
  restart). If it has the lower or same priority, it retries itself using as
  a new priority `max(new random priority, conflicting txn’s
priority - 1)`.

- **Writer encounters uncommitted write intent**:
  If the other write intent has been written by a transaction with a lower
  priority, the writer aborts the conflicting transaction. If the write
  intent has a higher or equal priority the transaction retries, using as a new
  priority _max(new random priority, conflicting txn’s priority - 1)_;
  the retry occurs after a short, randomized backoff interval.

- **Writer encounters newer committed value**:
  The committed value could also be an unresolved write intent made by a
  transaction that has already committed. The transaction restarts. On restart,
  the same priority is reused, but the candidate timestamp is moved forward
  to the encountered value's timestamp.

- **Writer encounters more recently read key**:
  The _read timestamp cache_ is consulted on each write at a node. If the write’s
  candidate timestamp is earlier than the low water mark on the cache itself
  (i.e. its last evicted timestamp) or if the key being written has a read
  timestamp later than the write’s candidate timestamp, this later timestamp
  value is returned with the write. A new timestamp forces a transaction
  restart only if it is serializable.
```

**File:** docs/design.md (L404-428)

```markdown
**Transaction management**

Transactions are managed by the client proxy (or gateway in SQL Azure
parlance). Unlike in Spanner, writes are not buffered but are sent
directly to all implicated ranges. This allows the transaction to abort
quickly if it encounters a write conflict. The client proxy keeps track
of all written keys in order to resolve write intents asynchronously upon
transaction completion. If a transaction commits successfully, all intents
are upgraded to committed. In the event a transaction is aborted, all written
intents are deleted. The client proxy doesn’t guarantee it will resolve intents.

In the event the client proxy restarts before the pending transaction is
committed, the dangling transaction would continue to "live" until
aborted by another transaction. Transactions periodically heartbeat
their transaction record to maintain liveness.
Transactions encountered by readers or writers with dangling intents
which haven’t been heartbeat within the required interval are aborted.
In the event the proxy restarts after a transaction commits but before
the asynchronous resolution is complete, the dangling intents are upgraded
when encountered by future readers and writers and the system does
not depend on their timely resolution for correctness.

An exploration of retries with contention and abort times with abandoned
transaction is
[here](https://docs.google.com/document/d/1kBCu4sdGAnvLqpT-_2vaTbomNmX3_saayWEGYu1j7mQ/edit?usp=sharing).
```

**File:** docs/design.md (L471-512)

```markdown
**Choosing a Timestamp**

A key challenge of reading data in a distributed system with clock offset
is choosing a timestamp guaranteed to be greater than the latest
timestamp of any committed transaction (in absolute time). No system can
claim consistency and fail to read already-committed data.

Accomplishing consistency for transactions (or just single operations)
accessing a single node is easy. The timestamp is assigned by the node
itself, so it is guaranteed to be at a greater timestamp than all the
existing timestamped data on the node.

For multiple nodes, the timestamp of the node coordinating the
transaction `t` is used. In addition, a maximum timestamp `t+ε` is
supplied to provide an upper bound on timestamps for already-committed
data (`ε` is the maximum clock offset). As the transaction progresses, any
data read which have timestamps greater than `t` but less than `t+ε`
cause the transaction to abort and retry with the conflicting timestamp
t<sub>c</sub>, where t<sub>c</sub> \> t. The maximum timestamp `t+ε` remains
the same. This implies that transaction restarts due to clock uncertainty
can only happen on a time interval of length `ε`.

We apply another optimization to reduce the restarts caused
by uncertainty. Upon restarting, the transaction not only takes
into account t<sub>c</sub>, but the timestamp of the node at the time
of the uncertain read t<sub>node</sub>. The larger of those two timestamps
t<sub>c</sub> and t<sub>node</sub> (likely equal to the latter) is used
to increase the read timestamp. Additionally, the conflicting node is
marked as “certain”. Then, for future reads to that node within the
transaction, we set `MaxTimestamp = Read Timestamp`, preventing further
uncertainty restarts.

Correctness follows from the fact that we know that at the time of the read,
there exists no version of any key on that node with a higher timestamp than
t<sub>node</sub>. Upon a restart caused by the node, if the transaction
encounters a key with a higher timestamp, it knows that in absolute time,
the value was written after t<sub>node</sub> was obtained, i.e. after the
uncertain read. Hence the transaction can move forward reading an older version
of the data (at the transaction's timestamp). This limits the time uncertainty
restarts attributed to a node to at most one. The tradeoff is that we might
pick a timestamp larger than the optimal one (> highest conflicting timestamp),
resulting in the possibility of a few more conflicts.
```

**File:** docs/design.md (L571-576)

```markdown
- `\x04{desc,node,range,store}-idegen`: ID generation oracles for various component types.
- `\x04status-node-<varint encoded Store ID>`: Store runtime metadata.
- `\x04tsd<key>`: Time-series data key.
- `<key>`: A user key. In practice, these keys are managed by the SQL
  subsystem, which employs its own key anatomy.
```

**File:** docs/design.md (L596-606)

```markdown
# Self Repair

If a store has not been heard from (gossiped their descriptors) in some time,
the default setting being 5 minutes, the cluster will consider this store to be
dead. When this happens, all ranges that have replicas on that store are
determined to be unavailable and removed. These ranges will then upreplicate
themselves to other available stores until their desired replication factor is
again met. If 50% or more of the replicas are unavailable at the same time,
there is no quorum and the whole range will be considered unavailable until at
least greater than 50% of the replicas are again available.
```

**File:** docs/design.md (L609-624)

```markdown
As more data are added to the system, some stores may grow faster than others.
To combat this and to spread the overall load across the full cluster, replicas
will be moved between stores maintaining the desired replication factor. The
heuristics used to perform this rebalancing include:

- the number of replicas per store
- the total size of the data used per store
- free space available per store

In the future, some other factors that might be considered include:

- cpu/network load per store
- ranges that are used together often in queries
- number of active ranges per store
- number of range leases held per store
```

**File:** docs/design.md (L625-769)

```markdown
# Range Metadata

The default approximate size of a range is 64M (2\^26 B). In order to
support 1P (2\^50 B) of logical data, metadata is needed for roughly
2\^(50 - 26) = 2\^24 ranges. A reasonable upper bound on range metadata
size is roughly 256 bytes (3\*12 bytes for the triplicated node
locations and 220 bytes for the range key itself). 2\^24 ranges \* 2\^8
B would require roughly 4G (2\^32 B) to store--too much to duplicate
between machines. Our conclusion is that range metadata must be
distributed for large installations.

To keep key lookups relatively fast in the presence of distributed metadata,
we store all the top-level metadata in a single range (the first range). These
top-level metadata keys are known as _meta1_ keys, and are prefixed such that
they sort to the beginning of the key space. Given the metadata size of 256
bytes given above, a single 64M range would support 64M/256B = 2\^18 ranges,
which gives a total storage of 64M \* 2\^18 = 16T. To support the 1P quoted
above, we need two levels of indirection, where the first level addresses the
second, and the second addresses user data. With two levels of indirection, we
can address 2\^(18 + 18) = 2\^36 ranges; each range addresses 2\^26 B, and
altogether we address 2\^(36+26) B = 2\^62 B = 4E of user data.

For a given user-addressable `key1`, the associated _meta1_ record is found
at the successor key to `key1` in the _meta1_ space. Since the _meta1_ space
is sparse, the successor key is defined as the next key which is present. The
_meta1_ record identifies the range containing the _meta2_ record, which is
found using the same process. The _meta2_ record identifies the range
containing `key1`, which is again found the same way (see examples below).

Concretely, metadata keys are prefixed by `\x02` (meta1) and `\x03`
(meta2); the prefixes `\x02` and `\x03` provide for the desired
sorting behaviour. Thus, `key1`'s _meta1_ record will reside at the
successor key to `\x02<key1>`.

Note: we append the end key of each range to meta{1,2} records because
the RocksDB iterator only supports a Seek() interface which acts as a
Ceil(). Using the start key of the range would cause Seek() to find the
key _after_ the meta indexing record we’re looking for, which would
result in having to back the iterator up, an option which is both less
efficient and not available in all cases.

The following example shows the directory structure for a map with
three ranges worth of data. Ellipses indicate additional key/value
pairs to fill an entire range of data. For clarity, the examples use
`meta1` and `meta2` to refer to the prefixes `\x02` and `\x03`. Except
for the fact that splitting ranges requires updates to the range
metadata with knowledge of the metadata layout, the range metadata
itself requires no special treatment or bootstrapping.

**Range 0** (located on servers `dcrama1:8000`, `dcrama2:8000`,
`dcrama3:8000`)

- `meta1\xff`: `dcrama1:8000`, `dcrama2:8000`, `dcrama3:8000`
- `meta2<lastkey0>`: `dcrama1:8000`, `dcrama2:8000`, `dcrama3:8000`
- `meta2<lastkey1>`: `dcrama4:8000`, `dcrama5:8000`, `dcrama6:8000`
- `meta2\xff`: `dcrama7:8000`, `dcrama8:8000`, `dcrama9:8000`
- ...
- `<lastkey0>`: `<lastvalue0>`

**Range 1** (located on servers `dcrama4:8000`, `dcrama5:8000`,
`dcrama6:8000`)

- ...
- `<lastkey1>`: `<lastvalue1>`

**Range 2** (located on servers `dcrama7:8000`, `dcrama8:8000`,
`dcrama9:8000`)

- ...
- `<lastkey2>`: `<lastvalue2>`

Consider a simpler example of a map containing less than a single
range of data. In this case, all range metadata and all data are
located in the same range:

**Range 0** (located on servers `dcrama1:8000`, `dcrama2:8000`,
`dcrama3:8000`)\*

- `meta1\xff`: `dcrama1:8000`, `dcrama2:8000`, `dcrama3:8000`
- `meta2\xff`: `dcrama1:8000`, `dcrama2:8000`, `dcrama3:8000`
- `<key0>`: `<value0>`
- `...`

Finally, a map large enough to need both levels of indirection would
look like (note that instead of showing range replicas, this
example is simplified to just show range indexes):

**Range 0**

- `meta1<lastkeyN-1>`: Range 0
- `meta1\xff`: Range 1
- `meta2<lastkey1>`: Range 1
- `meta2<lastkey2>`: Range 2
- `meta2<lastkey3>`: Range 3
- ...
- `meta2<lastkeyN-1>`: Range 262143

**Range 1**

- `meta2<lastkeyN>`: Range 262144
- `meta2<lastkeyN+1>`: Range 262145
- ...
- `meta2\xff`: Range 500,000
- ...
- `<lastkey1>`: `<lastvalue1>`

**Range 2**

- ...
- `<lastkey2>`: `<lastvalue2>`

**Range 3**

- ...
- `<lastkey3>`: `<lastvalue3>`

**Range 262144**

- ...
- `<lastkeyN>`: `<lastvalueN>`

**Range 262145**

- ...
- `<lastkeyN+1>`: `<lastvalueN+1>`

Note that the choice of range `262144` is just an approximation. The
actual number of ranges addressable via a single metadata range is
dependent on the size of the keys. If efforts are made to keep key sizes
small, the total number of addressable ranges would increase and vice
versa.

From the examples above it’s clear that key location lookups require at
most three reads to get the value for `<key>`:

1. lower bound of `meta1<key>`
2. lower bound of `meta2<key>`,
3. `<key>`.

For small maps, the entire lookup is satisfied in a single RPC to Range 0. Maps
containing less than 16T of data would require two lookups. Clients cache both
levels of range metadata, and we expect that data locality for individual
clients will be high. Clients may end up with stale cache entries. If on a
lookup, the range consulted does not match the client’s expectations, the
client evicts the stale entries and possibly does a new lookup.
```

**File:** docs/design.md (L792-798)

```markdown
layer of optimization to account for the fact that a single Node may have
millions of consensus groups (one for each Range). Areas of optimization
are chiefly coalesced heartbeats (so that the number of nodes dictates the
number of heartbeats as opposed to the much larger number of ranges) and
batch processing of requests.
Future optimizations may include two-phase elections and quiescent ranges
(i.e. stopping traffic completely for inactive ranges).
```

**File:** docs/design.md (L800-854)

```markdown
# Range Leases

As outlined in the Raft section, the replicas of a Range are organized as a
Raft group and execute commands from their shared commit log. Going through
Raft is an expensive operation though, and there are tasks which should only be
carried out by a single replica at a time (as opposed to all of them).
In particular, it is desirable to serve authoritative reads from a single
Replica (ideally from more than one, but that is far more difficult).

For these reasons, Cockroach introduces the concept of **Range Leases**:
This is a lease held for a slice of (database, i.e. hybrid logical) time.
A replica establishes itself as owning the lease on a range by committing
a special lease acquisition log entry through raft. The log entry contains
the replica node's epoch from the node liveness table--a system
table containing an epoch and an expiration time for each node. A node is
responsible for continuously updating the expiration time for its entry
in the liveness table. Once the lease has been committed through raft
the replica becomes the lease holder as soon as it applies the lease
acquisition command, guaranteeing that when it uses the lease it has
already applied all prior writes on the replica and can see them locally.

To prevent two nodes from acquiring the lease, the requestor includes a copy
of the lease that it believes to be valid at the time it requests the lease.
If that lease is still valid when the new lease is applied, it is granted,
or another lease is granted in the interim and the requested lease is
ignored. A lease can move from node A to node B only after node A's
liveness record has expired and its epoch has been incremented.

Note: range leases for ranges within the node liveness table keyspace and
all ranges that precede it, including meta1 and meta2, are not managed using
the above mechanism to prevent circular dependencies.

A replica holding a lease at a specific epoch can use the lease as long as
the node epoch hasn't changed and the expiration time hasn't passed.
The replica holding the lease may satisfy reads locally, without incurring the
overhead of going through Raft, and is in charge or involved in handling
Range-specific maintenance tasks such as splitting, merging and rebalancing

All Reads and writes are generally addressed to the replica holding
the lease; if none does, any replica may be addressed, causing it to try
to obtain the lease synchronously. Requests received by a non-lease holder
(for the HLC timestamp specified in the request's header) fail with an
error pointing at the replica's last known lease holder. These requests
are retried transparently with the updated lease by the gateway node and
never reach the client.

## Colocation with Raft leadership

The range lease is completely separate from Raft leadership, and so without
further efforts, Raft leadership and the Range lease might not be held by the
same Replica. Since it's expensive to not have these two roles colocated (the
lease holder has to forward each proposal to the leader, adding costly RPC
round-trips), each lease renewal or transfer also attempts to colocate them.
In practice, that means that the mismatch is rare and self-corrects quickly.
```

**File:** docs/design.md (L855-897)

```markdown
## Command Execution Flow

This subsection describes how a lease holder replica processes a
read/write command in more details. Each command specifies (1) a key
(or a range of keys) that the command accesses and (2) the ID of a
range which the key(s) belongs to. When receiving a command, a node
looks up a range by the specified Range ID and checks if the range is
still responsible for the supplied keys. If any of the keys do not
belong to the range, the node returns an error so that the client will
retry and send a request to a correct range.

When all the keys belong to the range, the node attempts to
process the command. If the command is an inconsistent read-only
command, it is processed immediately. If the command is a consistent
read or a write, the command is executed when both of the following
conditions hold:

- The range replica has a range lease.
- There are no other running commands whose keys overlap with
  the submitted command and cause read/write conflict.

When the first condition is not met, the replica attempts to acquire
a lease or returns an error so that the client will redirect the
command to the current lease holder. The second condition guarantees that
consistent read/write commands for a given key are sequentially
executed.

When the above two conditions are met, the lease holder replica processes the
command. Consistent reads are processed on the lease holder immediately.
Write commands are committed into the Raft log so that every replica
will execute the same commands. All commands produce deterministic
results so that the range replicas keep consistent states among them.

When a write command completes, all the replica updates their response
cache to ensure idempotency. When a read command completes, the lease holder
replica updates its timestamp cache to keep track of the latest read
for a given key.

There is a chance that a range lease gets expired while a command is
executed. Before executing a command, each replica checks if a replica
proposing the command has a still lease. When the lease has been
expired, the command will be rejected by the replica.
```

**File:** docs/design.md (L900-932)

```markdown
Nodes split or merge ranges based on whether they exceed maximum or
minimum thresholds for capacity or load. Ranges exceeding maximums for
either capacity or load are split; ranges below minimums for _both_
capacity and load are merged.

Ranges maintain the same accounting statistics as accounting key
prefixes. These boil down to a time series of data points with minute
granularity. Everything from number of bytes to read/write queue sizes.
Arbitrary distillations of the accounting stats can be determined as the
basis for splitting / merging. Two sensible metrics for use with
split/merge are range size in bytes and IOps. A good metric for
rebalancing a replica from one node to another would be total read/write
queue wait times. These metrics are gossipped, with each range / node
passing along relevant metrics if they’re in the bottom or top of the
range it’s aware of.

A range finding itself exceeding either capacity or load threshold
splits. To this end, the range lease holder computes an appropriate split key
candidate and issues the split through Raft. In contrast to splitting,
merging requires a range to be below the minimum threshold for both
capacity _and_ load. A range being merged chooses the smaller of the
ranges immediately preceding and succeeding it.

Splitting, merging, rebalancing and recovering all follow the same basic
algorithm for moving data between roach nodes. New target replicas are
created and added to the replica set of source range. Then each new
replica is brought up to date by either replaying the log in full or
copying a snapshot of the source replica data and then replaying the log
from the timestamp of the snapshot to catch up fully. Once the new
replicas are fully up to date, the range metadata is updated and old,
source replica(s) deleted if applicable.
```

**File:** docs/design.md (L994-1036)

```markdown
The gossip protocol itself contains two primary components:

- **Peer Selection**: each node maintains up to N peers with which it
  regularly communicates. It selects peers with an eye towards
  maximizing fanout. A peer node which itself communicates with an
  array of otherwise unknown nodes will be selected over one which
  communicates with a set containing significant overlap. Each time
  gossip is initiated, each nodes’ set of peers is exchanged. Each
  node is then free to incorporate the other’s peers as it sees fit.
  To avoid any node suffering from excess incoming requests, a node
  may refuse to answer a gossip exchange. Each node is biased
  towards answering requests from nodes without significant overlap
  and refusing requests otherwise.

  Peers are efficiently selected using a heuristic as described in
  [Agarwal & Trachtenberg (2006)](https://drive.google.com/file/d/0B9GCVTp_FHJISmFRTThkOEZSM1U/edit?usp=sharing).

  **TBD**: how to avoid partitions? Need to work out a simulation of
  the protocol to tune the behavior and see empirically how well it
  works.

- **Gossip Selection**: what to communicate. Gossip is divided into
  topics. Load characteristics (capacity per disk, cpu load, and
  state [e.g. draining, ok, failure]) are used to drive node
  allocation. Range statistics (range read/write load, missing
  replicas, unavailable ranges) and network topology (inter-rack
  bandwidth/latency, inter-datacenter bandwidth/latency, subnet
  outages) are used for determining when to split ranges, when to
  recover replicas vs. wait for network connectivity, and for
  debugging / sysops. In all cases, a set of minimums and a set of
  maximums is propagated; each node applies its own view of the
  world to augment the values. Each minimum and maximum value is
  tagged with the reporting node and other accompanying contextual
  information. Each topic of gossip has its own protobuf to hold the
  structured data. The number of items of gossip in each topic is
  limited by a configurable bound.

  For efficiency, nodes assign each new item of gossip a sequence
  number and keep track of the highest sequence number each peer
  node has seen. Each round of gossip communicates only the delta
  containing new items.
```

**File:** docs/design.md (L1120-1134)

```markdown
The query plan is implemented as a tree of objects which describe the
high-level data operations needed to resolve the query, for example
"join", "index join", "scan", "group", etc.

The query plan objects currently also embed the run-time state needed
for the execution of the query plan. Once the SQL query plan is ready,
methods on these objects then carry the execution out in the fashion
of "generators" in other programming languages: each node _starts_ its
children nodes and from that point forward each child node serves as a
_generator_ for a stream of result rows, which the parent node can
consume and transform incrementally and present to its own parent node
also as a generator.

The top-level planner consumes the data produced by the top node of
the query plan and returns it to the client via pgwire.
```

**File:** docs/design.md (L1136-1183)

```markdown
## Data mapping between the SQL model and KV

Every SQL table has a primary key in CockroachDB. (If a table is created
without one, an implicit primary key is provided automatically.)
The table identifier, followed by the value of the primary key for
each row, are encoded as the _prefix_ of a key in the underlying KV
store.

Each remaining column or _column family_ in the table is then encoded
as a value in the underlying KV store, and the column/family identifier
is appended as _suffix_ to the KV key.

For example:

- after table `customers` is created in a database `mydb` with a
  primary key column `name` and normal columns `address` and `URL`, the KV pairs
  to store the schema would be:

| Key                          | Values |
| ---------------------------- | ------ |
| `/system/databases/mydb/id`  | 51     |
| `/system/tables/customer/id` | 42     |
| `/system/desc/51/42/address` | 69     |
| `/system/desc/51/42/url`     | 66     |

(The numeric values on the right are chosen arbitrarily for the
example; the structure of the schema keys on the left is simplified
for the example and subject to change.) Each database/table/column
name is mapped to a spontaneously generated identifier, so as to
simplify renames.

Then for a single row in this table:

| Key               | Values                           |
| ----------------- | -------------------------------- |
| `/51/42/Apple/69` | `1 Infinite Loop, Cupertino, CA` |
| `/51/42/Apple/66` | `http://apple.com/`              |

Each key has the table prefix `/51/42` followed by the primary key
prefix `/Apple` followed by the column/family suffix (`/66`,
`/69`). The KV value is directly encoded from the SQL value.

Efficient storage for the keys is guaranteed by the underlying RocksDB engine
by means of prefix compression.

Finally, for SQL indexes, the KV key is formed using the SQL value of the
indexed columns, and the KV value is the KV key prefix of the rest of
the indexed row.
```

**File:** docs/design.md (L1185-1214)

```markdown
## Distributed SQL

Dist-SQL is a new execution framework being developed as of Q3 2016 with the
goal of distributing the processing of SQL queries.
See the [Distributed SQL
RFC](RFCS/20160421_distributed_sql.md)
for a detailed design of the subsystem; this section will serve as a summary.

Distributing the processing is desirable for multiple reasons:

- Remote-side filtering: when querying for a set of rows that match a filtering
  expression, instead of querying all the keys in certain ranges and processing
  the filters after receiving the data on the gateway node over the network,
  we'd like the filtering expression to be processed by the lease holder or
  remote node, saving on network traffic and related processing.
- For statements like `UPDATE .. WHERE` and `DELETE .. WHERE` we want to
  perform the query and the updates on the node which has the data (as opposed
  to receiving results at the gateway over the network, and then performing the
  update or deletion there, which involves additional round-trips).
- Parallelize SQL computation: when significant computation is required, we
  want to distribute it to multiple node, so that it scales with the amount of
  data involved. This applies to `JOIN`s, aggregation, sorting.

The approach we took was originally inspired by
[Sawzall](https://cloud.google.com/dataflow/model/programming-model) - a
project by Rob Pike et al. at Google that proposes a "shell" (high-level
language interpreter) to ease the exploitation of MapReduce. It provides a
clear separation between "local" processes which process a limited amount of
data and distributed computations, which are abstracted away behind a
restricted set of conceptual constructs.
```

**File:** pkg/storage/engine.go (L34-80)

```go
// SimpleMVCCIterator is an interface for iterating over key/value pairs in an
// engine. SimpleMVCCIterator implementations are thread safe unless otherwise
// noted. SimpleMVCCIterator is a subset of the functionality offered by
// MVCCIterator.
//
// API invariants are asserted via assertSimpleMVCCIteratorInvariants().
//
// The iterator exposes both point keys and range keys. Range keys are only
// emitted when enabled via IterOptions.KeyTypes. Currently, all range keys are
// MVCC range tombstones, and this is enforced during writes.
//
// Range keys and point keys exist separately in Pebble. A specific key position
// can have both a point key and multiple range keys overlapping it. Their
// properties are accessed via:
//
// HasPointAndRange(): Key types present at the current position.
// UnsafeKey():        Current position (point key if any).
// UnsafeValue():      Current point key value (if any).
// RangeBounds():      Start,end bounds of range keys at current position.
// RangeKeys():        All range keys/values overlapping current position.
//
// Consider the following point keys and range keys:
//
//	4: a4  b4
//	3: [-------)
//	2: [-------)
//	1:     b1  c1
//	   a   b   c
//
// Range keys cover a span between two roachpb.Key bounds (start inclusive, end
// exclusive) and contain timestamp/value pairs. They overlap *all* point key
// versions within their key bounds regardless of timestamp. For example, when
// the iterator is positioned on b@4, it will also expose [a-c)@3 and [a-c)@2.
//
// During iteration with IterKeyTypePointsAndRanges, range keys are emitted at
// their start key and at every overlapping point key. For example, iterating
// across the above span would emit this sequence:
//
// UnsafeKey HasPointAndRange UnsafeValue RangeKeys
// a         false,true       -           [a-c)@3 [a-c)@2
// a@4       true,true        a4          [a-c)@3 [a-c)@2
// b@4       true,true        b4          [a-c)@3 [a-c)@2
// b@1       true,true        b1          [a-c)@3 [a-c)@2
// c@1       true,false       c1          -
//
// MVCCIterator reverse iteration yields the above sequence in reverse.
// Notably, bare range keys are still emitted at their start key (not end key),
```

**File:** pkg/storage/doc.go (L6-16)

```go
/*
Package storage provides low-level storage. It interacts with storage
backends (e.g. LevelDB, RocksDB, etc.) via the Engine interface. At
one level higher, MVCC provides multi-version concurrency control
capability on top of an Engine instance.

The Engine interface provides an API for key-value stores. InMem
implements an in-memory engine using a sorted map. RocksDB implements
an engine for data stored to local disk using RocksDB, a variant of
LevelDB.

```

**File:** pkg/storage/doc.go (L22-36)

```go
# Notes on MVCC architecture

Each MVCC value contains a metadata key/value pair and one or more
version key/value pairs. The MVCC metadata key is the actual key for
the value, using the util/encoding.EncodeBytes scheme. The MVCC
metadata value is of type MVCCMetadata and contains the most recent
version timestamp and an optional roachpb.Transaction message. If
set, the most recent version of the MVCC value is a transactional
"intent". It also contains some information on the size of the most
recent version's key and value for efficient stat counter
computations. Note that it is not necessary to explicitly store the
MVCC metadata as its contents can be reconstructed from the most
recent versioned value as long as an intent is not present. The
implementation takes advantage of this and deletes the MVCC metadata
when possible.
```

**File:** pkg/storage/doc.go (L38-55)

```go
Each MVCC version key/value pair has a key which is also
binary-encoded, but is suffixed with a decreasing, big-endian encoding
of the timestamp (eight bytes for the nanosecond wall time, followed
by four bytes for the logical time except for meta key value pairs,
for which the timestamp is implicit). The MVCC version value is
a message of type roachpb.Value. A deletion is indicated by an
empty value. Note that an empty roachpb.Value will encode to
a non-empty byte slice. The decreasing encoding on the timestamp sorts
the most recent version directly after the metadata key, which is
treated specially by the RocksDB comparator (by making the zero
timestamp sort first). This increases the likelihood that an
Engine.Get() of the MVCC metadata will get the same block containing
the most recent version, even if there are many versions. We rely on
getting the MVCC metadata key/value and then using it to directly get
the MVCC version using the metadata's most recent version timestamp.
This avoids using an expensive merge iterator to scan the most recent
version. It also allows us to leverage RocksDB's bloom filters.

```

**File:** pkg/storage/doc.go (L56-65)

```go
The following is an example of the sort order for MVCC key/value pairs:

	...
	keyA: MVCCMetadata of keyA
	keyA_Timestamp_n: value of version_n
	keyA_Timestamp_n-1: value of version_n-1
	...
	keyA_Timestamp_0: value of version_0
	keyB: MVCCMetadata of keyB

```

**File:** pkg/storage/doc.go (L88-96)

```go
Cockroach needs to store would be efficient or possible using MVCC.
Examples include transaction records, abort span entries, stats
counters, time series data, and system-local config values. However,
supporting a mix of encodings is problematic in terms of resulting
complexity. So Cockroach treats an MVCC timestamp of zero to mean an
inlined, non-versioned value. These values are replaced if they exist
on a Put operation and are cleared from the engine on a delete.
Importantly, zero-timestamped MVCC values may be merged, as is
necessary for stats counters and time series data.
```

**File:** pkg/util/hlc/hlc.go (L29-80)

```go
// Clock is a hybrid logical clock. Objects of this
// type model causality while maintaining a relation
// to physical time. Roughly speaking, timestamps
// consist of the largest wall clock time among all
// events, and a logical clock that ticks whenever
// an event happens in the future of the local physical
// clock.
// The data structure is thread safe and thus can safely
// be shared by multiple goroutines.
type Clock struct {
	// wallClock is used to read the current clock.
	wallClock WallClock

	// maxOffset is the maximal clock skew between any two nodes in the cluster,
	// as promised by the operator. See MaxOffset().
	//
	// TODO(kv): make this dynamic in the distant future, see
	// https://github.com/cockroachdb/cockroach/issues/75564
	maxOffset time.Duration

	// toleratedOffset is the tolerated clock skew with other cluster nodes,
	// beyond which the node will self-terminate. See ToleratedOffset().
	toleratedOffset time.Duration

	// logger is used when forward or backwards jumps are
	// detected.
	logger Logger

	// lastPhysicalTime reports the last measured physical time. This
	// is used to detect clock jumps. The field is accessed atomically.
	// This field isn't part of the mutex below to prevent
	// a second mutex acquisition in Now()
	lastPhysicalTime int64

	// monotonicityErrorsCount indicate how often this clock was
	// observed to jump backwards. The field is accessed atomically.
	monotonicityErrorsCount int32

	// forwardClockJumpCheckEnabled specifies whether to panic on forward
	// clock jumps. If set to 1, then jumps will cause panic. If set to 0,
	// the check is disabled. The field is accessed atomically.
	forwardClockJumpCheckEnabled int32

	mu struct {
		syncutil.Mutex

		// timestamp is the current HLC time. The timestamp.WallTime field must
		// be updated atomically, even though it is protected by a mutex - this
		// enables a fast path for reading the wall time without grabbing the
		// lock.
		timestamp ClockTimestamp

```

**File:** pkg/kv/kvserver/tscache/cache.go (L29-60)

```go
// key ranges were read from and written to. The structure serves to protect
// against violations of Snapshot Isolation, which requires that the outcome of
// reads must be preserved even in the presence of read-write conflicts (i.e. a
// write to a key at a lower timestamp than a previous read must not succeed).
// Cache corresponds to the "status oracle" discussed in Yabandeh's A Critique
// of Snapshot Isolation.
//
// The cache is updated after the completion of each read operation with the
// range of all keys that the request was predicated upon. It is then consulted
// for each write operation, allowing them to detect read-write violations that
// would allow them to write "under" a read that has already been performed.
//
// The cache is size-limited, so to prevent read-write conflicts for arbitrarily
// old requests, it pessimistically maintains a “low water mark”. This value
// always ratchets with monotonic increases and is equivalent to the earliest
// timestamp of any key range that is present in the cache. If a write operation
// writes to a key not present in the cache, the “low water mark” is consulted
// instead to determine read-write conflicts. The low water mark is initialized
// to the current system time plus the maximum clock offset.
//
// All Cache implementations are safe for concurrent use by multiple goroutines.
type Cache interface {
	// Add adds the specified timestamp to the cache covering the range of keys
	// from start to end. If end is nil, the range covers the start key only.
	// An empty txnID can be passed when the operation is not done on behalf of a
	// particular txn.
	Add(ctx context.Context, start, end roachpb.Key, ts hlc.Timestamp, txnID uuid.UUID)

	// GetMax returns the maximum timestamp which overlaps the interval spanning
	// from start to end. If that maximum timestamp belongs to a single
	// transaction, that transaction's ID is returned. Otherwise, if that maximum
	// is shared between multiple transactions, no transaction ID is returned.
```

**File:** pkg/raft/doc.go (L19-26)

```go
Package raft sends and receives messages in the Protocol Buffer format
defined in the raftpb package.

Raft is a protocol with which a cluster of nodes can maintain a replicated state machine.
The state machine is kept in sync through the use of a replicated log.
For more details on Raft, see "In Search of an Understandable Consensus Algorithm"
(https://raft.github.io/raft.pdf) by Diego Ongaro and John Ousterhout.

```

**File:** pkg/raft/doc.go (L68-144)

```go
Now that you are holding onto a Node you have a few responsibilities:

First, you must read from the Node.Ready() channel and process the updates
it contains. These steps may be performed in parallel, except as noted in step
2.

1. Write HardState, Entries, and Snapshot to persistent storage if they are
not empty. Note that when writing an Entry with Index i, any
previously-persisted entries with Index >= i must be discarded.

2. Send all Messages to the nodes named in the To field. It is important that
no messages be sent until the latest HardState has been persisted to disk,
and all Entries written by any previous Ready batch (Messages may be sent while
entries from the same batch are being persisted). To reduce the I/O latency, an
optimization can be applied to make leader write to disk in parallel with its
followers (as explained at section 10.2.1 in Raft thesis). If any Message has type
MsgSnap, call Node.ReportSnapshot() after it has been sent (these messages may be
large).

Note: Marshalling messages is not thread-safe; it is important that you
make sure that no new entries are persisted while marshalling.
The easiest way to achieve this is to serialize the messages directly inside
your main raft loop.

3. Apply Snapshot (if any) and CommittedEntries to the state machine.
If any committed Entry has Type EntryConfChange, call Node.ApplyConfChange()
to apply it to the node. The configuration change may be cancelled at this point
by setting the NodeID field to zero before calling ApplyConfChange
(but ApplyConfChange must be called one way or the other, and the decision to cancel
must be based solely on the state machine and not external information such as
the observed health of the node).

4. Call Node.Advance() to signal readiness for the next batch of updates.
This may be done at any time after step 1, although all updates must be processed
in the order they were returned by Ready.

Second, all persisted log entries must be made available via an
implementation of the Storage interface. The provided MemoryStorage
type can be used for this (if you repopulate its state upon a
restart), or you can supply your own disk-backed implementation.

Third, when you receive a message from another node, pass it to Node.Step:

	func recvRaftRPC(ctx context.Context, m raftpb.Message) {
		n.Step(ctx, m)
	}

Finally, you need to call Node.Tick() at regular intervals (probably
via a time.Ticker). Raft has two important timeouts: heartbeat and the
election timeout. However, internally to the raft package time is
represented by an abstract "tick".

The total state machine handling loop will look something like this:

	for {
	  select {
	  case <-s.Ticker:
	    n.Tick()
	  case rd := <-s.Node.Ready():
	    saveToStorage(rd.State, rd.Entries, rd.Snapshot)
	    send(rd.Messages)
	    if !raft.IsEmptySnap(rd.Snapshot) {
	      processSnapshot(rd.Snapshot)
	    }
	    for _, entry := range rd.CommittedEntries {
	      process(entry)
	      if entry.Type == raftpb.EntryConfChange {
	        var cc raftpb.ConfChange
	        cc.Unmarshal(entry.Data)
	        s.Node.ApplyConfChange(cc)
	      }
	    }
	    s.Node.Advance()
	  case <-s.done:
	    return
	  }
	}
```

**File:** pkg/raft/doc.go (L171-220)

```go
# Usage with Asynchronous Storage Writes

The library can be configured with an alternate interface for local storage
writes that can provide better performance in the presence of high proposal
concurrency by minimizing interference between proposals. This feature is called
AsynchronousStorageWrites, and can be enabled using the flag on the Config
struct with the same name.

When Asynchronous Storage Writes is enabled, the responsibility of code using
the library is different from what was presented above. Users still read from
the Node.Ready() channel. However, they process the updates it contains in a
different manner. Users no longer consult the HardState, Entries, and Snapshot
fields (steps 1 and 3 above). They also no longer call Node.Advance() to
indicate that they have processed all entries in the Ready (step 4 above).
Instead, all local storage operations are also communicated through messages
present in the Ready.Message slice.

The local storage messages come in two flavors. The first flavor is log append
messages, which target a LocalAppendThread and carry Entries, HardState, and a
Snapshot. The second flavor is entry application messages, which target a
LocalApplyThread and carry CommittedEntries. Messages to the same target must be
reliably processed in order. Messages to different targets can be processed in
any order.

Each local storage message carries a slice of response messages that must
delivered after the corresponding storage write has been completed. These
responses may target the same node or may target other nodes.

With Asynchronous Storage Writes enabled, the total state machine handling loop
will look something like this:

	for {
	  select {
	  case <-s.Ticker:
	    n.Tick()
	  case rd := <-s.Node.Ready():
	    for _, m := range rd.Messages {
	      switch m.To {
	      case raft.LocalAppendThread:
	        toAppend <- m
	      case raft.LocalApplyThread:
	        toApply <-m
	      default:
	        sendOverNetwork(m)
	      }
	    }
	  case <-s.done:
	    return
	  }
	}
```

**File:** pkg/kv/kvserver/concurrency/concurrency_control.go (L27-65)

```go
// Manager is a structure that sequences incoming requests and provides
// isolation between requests that intend to perform conflicting operations.
// During sequencing, conflicts are discovered and any found are resolved
// through a combination of passive queuing and active pushing. Once a request
// has been sequenced, it is free to evaluate without concerns of conflicting
// with other in-flight requests due to the isolation provided by the manager.
// This isolation is guaranteed for the lifetime of the request but terminates
// once the request completes.
//
// Transactions require isolation both within requests and across requests. The
// manager accommodates this by allowing transactional requests to acquire
// locks, which outlive the requests themselves. Locks extend the duration of
// the isolation provided over specific keys to the lifetime of the lock-holder
// transaction itself. They are (typically) only released when the transaction
// commits or aborts. Other requests that find these locks while being sequenced
// wait on them to be released in a queue before proceeding. Because locks are
// checked during sequencing, requests are guaranteed access to all declared
// keys after they have been sequenced. In other words, locks don't need to be
// checked again during evaluation.
//
// However, at the time of writing, not all locks are stored directly under the
// manager's control, so not all locks are discoverable during sequencing.
// Specifically, write intents (replicated, exclusive locks) are stored inline
// in the MVCC keyspace, so they are not detectable until request evaluation
// time. To accommodate this form of lock storage, the manager exposes a
// HandleLockConflictError method, which can be used in conjunction with a retry
// loop around evaluation to integrate external locks with the concurrency
// manager structure. In the future, we intend to pull all locks, including
// those associated with write intents, into the concurrency manager directly
// through a replicated lock table structure.
//
// Fairness is ensured between requests. In general, if any two requests
// conflict then the request that arrived first will be sequenced first. As
// such, sequencing guarantees FIFO semantics. The primary exception to this is
// that a request that is part of a transaction which has already acquired a
// lock does not need to wait on that lock during sequencing, and can therefore
// ignore any queue that has formed on the lock. For other exceptions, see the
// later comment for lockTable.
//
```

**File:** pkg/sql/parser/parse.go (L38-45)

```go
// package.
type Parser struct {
	scanner    scanner.SQLScanner
	lexer      lexer
	parserImpl sqlParserImpl
	tokBuf     [8]sqlSymType
	stmtBuf    [1]statements.Statement[tree.Statement]
}
```

**File:** pkg/sql/opt/doc.go (L7-14)

```go
Package opt contains the Cockroach SQL optimizer. The optimizer transforms the
AST of a SQL query into a physical query plan for execution. Naive execution of
a SQL query can be prohibitively expensive, because SQL specifies the desired
results and not how to achieve them. A given SQL query can have thousands of
equivalent query plans with vastly different execution times. The Cockroach
optimizer is cost-based, meaning that it enumerates some or all of these
alternate plans and chooses the one with the lowest estimated cost.

```

**File:** pkg/sql/opt/doc.go (L88-113)

```go
The analyze phase ensures that the AST obeys all SQL semantic rules, and
annotates the AST with information that will be used by later phases. In
addition, some simple transforms are applied to the AST in order to simplify
handling in later phases. Semantic rules are many and varied; this document
describes a few major categories of semantic checks and rewrites.

"Name resolution" binds table, column, and other references. Each name must be
matched to the appropriate schema object, and an error reported if no matching
object can be found. Name binding can result in AST annotations that make it
easy for other components to find the target object, or rewrites that replace
unbound name nodes with new nodes that are easier to handle (e.g. IndexedVar).

"Constant folding" rewrites expressions that have constant inputs. For example,
1+1 would be folded to 2. Cockroach's typing rules assume that constants have
been folded, as there are some expressions that would otherwise produce a
semantic error if they are not first folded.

"Type inference" automatically determines the return data type of various SQL
expressions, based on the types of inputs, as well as the context in which the
expression is used. The AST is annotated with the resolved types for later use.

"Type checking" ensures that all inputs to SQL expressions and statements have
legal static types. For example, the CONCAT function only accepts zero or more
arguments that are statically typed as strings. Violation of the typing rules
produces a semantic error.

```

**File:** pkg/sql/opt/doc.go (L154-186)

```go
# Stats

Table statistics power both the cost model and the search of alternate query
plans. A simple example of where statistics guide the search of alternate query
plans is in join ordering:

	SELECT * FROM a JOIN b

In the absence of other opportunities, this might be implemented as a hash
join. With a hash join, we want to load the smaller set of rows (either from a
or b) into the hash table and then query that table while looping through the
larger set of rows. How do we know whether a or b is larger? We keep statistics
about the cardinality of a and b, i.e. the (approximate) number of different
values.

Simple table cardinality is sufficient for the above query but fails in other
queries. Consider:

	SELECT * FROM a JOIN b ON a.x = b.x WHERE a.y > 10

Table statistics might indicate that a contains 10x more data than b, but the
predicate a.y > 10 is filtering a chunk of the table. What we care about is
whether the result of the scan *after* filtering returns more rows than the
scan of b. This can be accomplished by making a determination of the
selectivity of the predicate a.y > 10 (the % of rows it will filter) and then
multiplying that selectivity by the cardinality of a. The common technique for
estimating selectivity is to collect a histogram on a.y.

The collection of table statistics occurs prior to receiving the query. As
such, the statistics are necessarily out of date and may be inaccurate. The
system may bound the inaccuracy by recomputing the stats based on how fast a
table is being modified. Or the system may notice when stat estimations are
inaccurate during query execution.
```

**File:** pkg/sql/opt/doc.go (L188-218)

```go
# Cost Model

The cost model takes an expression as input and computes an estimated "cost"
to execute that expression. The unit of "cost" can be arbitrary, though it is
desirable if it has some real world meaning such as expected execution time.
What is required is for the costs of different query plans to be comparable.
The optimizer seeks to find the shortest expected execution time for a query
and uses cost as a proxy for execution time.

Cost is roughly calculated by estimating how much time each node in the
expression tree will use to process all results and modeling how data flows
through the expression tree. Table statistics are used to power cardinality
estimates of base relations which in term power cardinality estimates of
intermediate relations. This is accomplished by propagating histograms of
column values from base relations up through intermediate nodes (e.g. combining
histograms from the two join inputs into a single histogram). Operator-specific
computations model the network, disk and CPU costs. The cost model should
include data layout and the specific operating environment. For example,
network RTT in one cluster might be vastly different than another.

Because the cost for a query plan is an estimate, there is an associated error.
This error might be implicit in the cost, or could be explicitly tracked. One
advantage to explicitly tracking the expected error is that it can allow
selecting a higher cost but lower expected error plan over a lower cost but
higher expected error plan. Where does the error come from? One source is the
innate inaccuracy of stats: selectivity estimation might be wildly off due to
an outlier value. Another source is the accumulated build up of estimation
errors the higher up in the query tree. Lastly, the cost model is making an
estimation for the execution time of an operation such as a network RTT. This
estimate can also be wildly inaccurate due to bursts of activity.

```

**File:** pkg/sql/opt/doc.go (L224-295)

```go

Memo is a data structure for efficiently storing a forest of query plans.
Conceptually, the memo is composed of a numbered set of equivalency classes
called groups where each group contains a set of logically equivalent
expressions. The different expressions in a single group are called memo
expressions (memo-ized expressions). A memo expression has a list of child
groups as its children rather than a list of individual expressions. The
forest is composed of every possible combination of parent expression with
its children, recursively applied.

Memo expressions can be relational (e.g. join) or scalar (e.g. <). Operators
are always both logical (specify results) and physical (specify results and a
particular implementation). This means that even a "raw" unoptimized expression
tree can be executed (naively). Both relational and scalar operators are
uniformly represented as nodes in memo expression trees, which facilitates tree
pattern matching and replacement.

Because memo groups contain logically equivalent expressions, all the memo
expressions in a group share the same logical properties. However, it's
possible for two logically equivalent expressions to be placed in different
memo groups. This occurs because determining logical equivalency of two
relational expressions is too complex to perform 100% correctly. A correctness
failure (i.e. considering two expressions logically equivalent when they are
not) results in invalid transformations and invalid plans. But placing two
logically equivalent expressions in different groups has a much gentler failure
mode: the memo and transformations are less efficient. Expressions within the
memo may have different physical properties. For example, a memo group might
contain both hash join and merge join expressions which produce the same set of
output rows, but produce them in different orders.

Expressions are inserted into the memo by the factory, which ensure that
expressions have been fully normalized before insertion (see the Prep section
for more details). A new group is created only when unique normalized
expressions are created by the factory during construction or rewrite of the
tree. Uniqueness is determined by computing the fingerprint for a memo
expression, which is simply the expression operator and its list of child
groups. For example, consider this query:

	SELECT * FROM a, b WHERE a.x = b.x

After insertion into the memo, the memo would contain these six groups:

	6: [inner-join [1 2 5]]
	5: [eq [3 4]]
	4: [variable b.x]
	3: [variable a.x]
	2: [scan b]
	1: [scan a]

The fingerprint for the inner-join expression is [inner-join [1 2 5]]. The
memo maintains a map from expression fingerprint to memo group which allows
quick determination of whether the normalized form of an expression already
exists in the memo.

The normalizing factory will never add more than one expression to a memo
group. But the explorer (see Search section for more details) does add
denormalized expressions to existing memo groups, since oftentimes one of these
equivalent, but denormalized expressions will have a lower cost than the
initial normalized expression added by the factory. For example, the join
commutativity transformation expands the memo like this:

	6: [inner-join [1 2 5]] [inner-join [2 1 5]]
	5: [eq [3 4]]
	4: [variable b.x]
	3: [variable a.x]
	2: [scan b]
	1: [scan a]

Notice that there are now two expressions in memo group 6. The coster (see Cost
Model section for more details) will estimate the execution cost of each
expression, and the optimizer will select the lowest cost alternative.

```

**File:** pkg/sql/opt/doc.go (L296-390)

```go
# Transforms

Transforms convert an input expression tree into zero or more logically
equivalent trees. Transforms consist of two parts: a "match pattern" and a
"replace pattern". Together, the match pattern and replace pattern are called a
"rule". Transform rules are categorized as "normalization" or "exploration"
rules.

If an expression in the tree matches the match pattern, then a new expression
will be constructed according to the replace pattern. Note that "replace" means
the new expression is a logical replacement for the existing expression, not
that the existing expression needs to physically be replaced. Depending on the
context, the existing expression may be discarded, or it may be retained side-
by-side with the new expression in the memo group.

Normalization rules are cost-agnostic, as they are always considered to be
beneficial. All normalization rules are implemented by the normalizing factory,
which does its best to map all logically equivalent expression trees to a
single canonical form from which searches can branch out. See the Prep section
for more details.

Exploration rules generate equivalent expression trees that must be costed in
order to determine the lowest cost alternative. All exploration rules are
implemented by the explorer, which is optimized to efficiently enumerate all
possible expression tree combinations in the memo in order to look for rule
matches. When it finds a match, the explorer applies the rule and adds an
equivalent expression to the existing memo group. See the Search section for
more details.

Some examples of transforms:

	Join commutativity
	Swaps the order of the inputs to an inner join.
		SELECT * FROM a, b => SELECT * FROM b, a

	Join associativity
	Reorders the children of a parent and child join
		SELECT * FROM (SELECT * FROM a, b), c
		=>
		SELECT * FROM (SELECT * FROM a, c), b

	Predicate pushdown
	Moves predicates below joins
		SELECT * FROM a, b USING (x) WHERE a.x < 10
		=>
		SELECT * FROM (SELECT * FROM a WHERE a.x < 10), b USING (x)

	Join elimination
	Removes unnecessary joins based on projected columns and foreign keys.
		SELECT a.x FROM a, b USING (x)
		=>
		SELECT a.x FROM a

	Distinct/group-by elimination
	Removes unnecessary distinct/group-by operations based on keys.
		SELECT DISTINCT a.x FROM a
		=>
		SELECT a.x FROM a

	Predicate inference
	Adds predicates based on filter conditions.
		SELECT * FROM a, b USING (x)
		=>
		SELECT * FROM a, b USING (x) WHERE a.x IS NOT NULL AND b.x IS NOT NULL

	Decorrelation
	Replaces correlated subqueries with semi-join, anti-join and apply ops.

	Scan to index scan
	Transforms scan operator into one or more index scans on covering indexes.

	Inner join to merge join
	Generates alternate merge-join operator from default inner-join operator.

Much of the optimizer's rule matching and application code is generated by a
tool called Optgen, short for "optimizer generator". Optgen is a domain-
specific language (DSL) that provides an intuitive syntax for defining
transform rules. Here is an example:

	[NormalizeEq]
	(Eq
	  $left:^(Variable)
	  $right:(Variable)
	)
	=>
	(Eq $right $left)

The expression above the arrow is the match pattern and the expression below
the arrow is the replace pattern. This example rule will match Eq expressions
which have a left input which is not a Variable operator and a right input
which is a Variable operator. The replace pattern will trigger a replacement
that reverses the two inputs. In addition, custom match and replace functions
can be defined in order to run arbitrary Go code.

# Prep
```

**File:** pkg/sql/opt/doc.go (L473-531)

```go
Search is the final phase of optimization. Search begins with a single
normalized tree that was created by the earlier phases. For each group, the
"explorer" component generates alternative expressions that are logically
equivalent to the normalized expression, but which may have very different
execution plans. The "coster" component computes the estimated cost for each
alternate expression. The optimizer remembers the "best expression" for each
group, for each set of physical properties required of that group.

Optimization of a group proceeds in two phases:

1. Compute the cost of any previously generated expressions. That set initially
contains only the group's normalized expression, but exploration may yield
additional expressions. Costing a parent expression requires that the children
first be costed, so costing triggers a recursive traversal of the memo groups.

2. Invoke the explorer to generate new equivalent expressions for the group.
Those new expressions are costed once the optimizer loops back to the first
phase.

In order to avoid a combinatorial explosion in the number of expression trees,
the optimizer utilizes the memo structure. Due to the large number of possible
plans for some queries, the optimizer cannot always explore all of them.
Therefore, it proceeds in multiple iterative "passes", until either it hits
some configured time or resource limit, or until an exhaustive search is
complete. As long as the search is allowed to complete, the best plan will be
found, just as in Volcano and Cascades.

The optimizer uses several techniques to maximize the chance that it finds the
best plan early on:

- As with Cascades, the search is highly directed, interleaving exploration
with costing in order to prune parts of the tree that cannot yield a better
plan. This contrasts with Volcano, which first generates all possible plans in
one global phase (exploration), and then determines the lowest cost plan in
another global phase (costing).

- The optimizer uses a simple hill climbing heuristic to make greedy progress
towards the best plan. During a given pass, the optimizer visits each group and
performs costing and exploration for that group. As long as doing that yields a
lower cost expression for the group, the optimizer will repeat those steps.
This finds a local maxima for each group during the current pass.

In order to avoid costing or exploring parts of the search space that cannot
yield a better plan, the optimizer performs aggressive "branch and bound
pruning". Each group expression is optimized with respect to a "budget"
parameter. As soon as this budget is exceeded, optimization of that expression
terminates. It's not uncommon for large sections of the search space to never
be costed or explored due to this pruning. Example:

	innerJoin
		left:  cost = 50
		right: cost = 75
		on:    cost = 25

If the current best expression for the group has a cost of 100, then the
optimizer does not need to cost or explore the "on" child of the join, and
does not need to cost the join itself. This is because the combined cost of
the left and right children already exceeds 100.
*/
```
