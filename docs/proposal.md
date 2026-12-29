# CockroachDB Properties You Can Re-Implement and Simulate on a Single Machine / k8s Cluster

CockroachDB is designed as a **layered architecture** where every concern is cleanly separated. Almost every one of its core properties can be simulated on a single machine (or a local k8s cluster where each pod is a "node"). Below is a structured breakdown.

---

## Architecture Overview

```mermaid
graph TD
    "SQL Client (pgwire)" --> "SQL Layer (planner / executor)"
    "SQL Layer (planner / executor)" --> "Distributed KV Layer (pkg/kv)"
    "Distributed KV Layer (pkg/kv)" --> "KV Server / Range (pkg/kv/kvserver)"
    "KV Server / Range (pkg/kv/kvserver)" --> "MVCC / Storage Engine (pkg/storage)"
    "KV Server / Range (pkg/kv/kvserver)" --> "Raft Consensus (pkg/raft)"
    "KV Server / Range (pkg/kv/kvserver)" --> "Gossip / Liveness"
```

The primary design goals are **scalability**, **strong consistency**, and **survivability**. [1](#0-0)

Everything is built on a **single, monolithic sorted map** from key to value — the ideal abstraction for a re-implementation since it maps cleanly to a simple in-memory or on-disk sorted data structure. [2](#0-1)

---

## Property 1 — Layered Key-Value Architecture with Range Partitioning

The KV map is divided into **Ranges** — contiguous segments of the keyspace. Each Range targets ~64MB and is the atomic unit of replication and movement. [3](#0-2)

Each store contains many ranges, and each node may have one or more stores. In your simulation, **each k8s pod = one node**; the "store" can be a local directory or in-memory map. [4](#0-3)

**What to re-implement:**

- A sorted key-space divided into `[start, end)` ranges
- Range descriptor metadata (which nodes hold replicas)
- `pkg/kv/kvserver` package which provides the `Store` and `Range` abstractions [5](#0-4)

---

## Property 2 — Two-Level Range Metadata (meta1 / meta2)

CockroachDB uses a **two-level indirection** scheme to locate any key. All top-level metadata is in Range 0 (meta1 keys); each meta1 entry points to meta2 entries which point to actual user data. [6](#0-5)

Key lookups require **at most 3 reads**; clients cache both levels. [7](#0-6)

**Simulatable:** Implement a routing table as a two-level in-memory sorted map that maps keys to "node addresses" (localhost:portN in your single-machine simulation).

---

## Property 3 — MVCC (Multi-Version Concurrency Control)

Every value is stored with an **HLC timestamp**, enabling historical reads, lock-free reads, and SI/SSI transactions. Old versions are garbage collected. [8](#0-7)

The storage engine (`pkg/storage`) provides the MVCC interface, and all ranges access the underlying engine via it. [9](#0-8)

**What to re-implement:**

- Each key stores a list of `(timestamp, value)` pairs (sorted by timestamp descending)
- Reads scan for the latest version `≤ read_timestamp`
- Writes append a new versioned entry

---

## Property 4 — Hybrid Logical Clock (HLC)

Each node maintains an HLC composed of a **physical wall clock component** and a **logical component** to break ties. This allows causality tracking across distributed nodes without perfectly synchronized clocks. [10](#0-9)

The actual `Clock` struct in `pkg/util/hlc/hlc.go` tracks the current HLC timestamp, max offset, and handles forward/backward clock jump detection. [11](#0-10)

**Simulatable on a single machine:** Use `time.Now()` as the physical component and an atomic counter as the logical component. Simulate "clock skew" between goroutines/pods by artificially offsetting the wall time.

---

## Property 5 — Raft Consensus Protocol (per Range)

Each range is backed by its own Raft group. The `pkg/raft` package implements the full Raft protocol — leader election, log replication, heartbeats, snapshots, and membership changes. [12](#0-11)

The Raft loop in `pkg/raft/doc.go` shows the exact interface: tick, propose, step, and apply. [13](#0-12)

**Simulatable:** Run 3 goroutines (or 3 k8s pods) per range, connected via in-process channels or gRPC. Each pod runs an independent Raft state machine. The `raft.NewMemoryStorage()` shown in the docs is perfect for a simulation. [14](#0-13)

---

## Property 6 — Range Leases

Beyond Raft, CockroachDB adds **Range Leases** — one replica is the "lease holder" for a slice of HLC time and can serve reads without going through Raft, reducing latency. [15](#0-14)

The lease holder is also responsible for range maintenance tasks (splits, merges, rebalancing). [16](#0-15)

**Simulatable:** Add a "lease" object to each range replica with an expiry timestamp; only the leaseholder processes reads locally.

---

## Property 7 — Distributed Transactions (SI / SSI) with Write Intents

Transactions are **lock-free** and use **write intents** — provisional MVCC values flagged as uncommitted. Commit = update the transaction record. Resolution of intents happens asynchronously. [17](#0-16)

Two isolation levels are supported:

- **SI** (Snapshot Isolation): allows write skew but very high performance
- **SSI** (Serializable Snapshot Isolation): default, no anomalies [18](#0-17)

Conflict resolution covers: reader-vs-intent, writer-vs-intent, writer-vs-newer-committed-value. [19](#0-18)

**Simulatable:** Write intents are just MVCC entries with an extra `intent=true` flag and a `txn_id`. Implement a transaction record store (another KV entry), and implement the conflict resolution logic in your "replica evaluate" layer.

---

## Property 8 — Timestamp Cache (Read-Write Conflict Prevention)

Each range keeps an in-memory **timestamp cache** — a bounded map from key range → latest read timestamp. Writes must be at a timestamp > the cache entry to prevent stale reads. [20](#0-19)

In CockroachDB this is implemented using an **interval skip-list** in `pkg/kv/kvserver/tscache/interval_skl.go`.

**Simulatable:** A simple sorted-interval map (e.g., an interval tree) per range suffices.

---

## Property 9 — Concurrency Control (Latch Manager + Lock Table)

The `pkg/kv/kvserver/concurrency` package provides two layers of in-range concurrency control:

- **Latch Manager**: serializes in-flight requests that touch overlapping key spans
- **Lock Table**: tracks held locks (write intents) and queues waiting transactions [21](#0-20)

**Simulatable:** Implement a per-range key-interval lock manager using a simple interval tree or B-tree.

---

## Property 10 — Node Liveness

Each node heartbeats a **node liveness record** in the KV store. If a node goes silent for > 5 minutes (default), it's considered dead and its ranges are re-replicated. [22](#0-21)

The `pkg/kv/kvserver/liveness/liveness.go` implements this.

**Simulatable on k8s:** Each pod periodically writes its liveness epoch to a shared store; a background goroutine in every pod checks peer liveness and triggers re-replication.

---

## Property 11 — Gossip Protocol for Cluster Discovery

CockroachDB uses a **gossip protocol** for cluster-wide metadata propagation (node capacities, range stats, network topology) without a centralized master. [23](#0-22)

The `pkg/gossip` package implements: peer selection (maximizing fanout), delta-based info exchange keyed by sequence number.

**Simulatable:** Each pod connects to a few known peers; periodically exchanges node descriptors, store capacities, and range stats.

---

## Property 12 — Range Splitting & Merging

Ranges split when they exceed a size or load threshold and merge when below a minimum. The split key is computed by the lease holder and committed through Raft. [24](#0-23)

This is implemented in `pkg/kv/kvserver/split/` (with `decider.go`, `weighted_finder.go`, `unweighted_finder.go`).

**Simulatable:** Track bytes-per-range; when > threshold, find the median key and create two new range descriptors.

---

## Property 13 — Replica Allocator / Rebalancer

The `pkg/kv/kvserver/allocator` decides where to place new replicas and when to move existing ones based on store capacity, replica count, and free space. [25](#0-24)

**Simulatable on k8s:** Implement a background goroutine that queries gossip for store stats and moves replicas from overloaded to underloaded pods.

---

## Property 14 — SQL Layer over KV

SQL tables are encoded directly into the KV store. Each row becomes one or more KV pairs: key = `/<table_id>/<primary_key>/<column_id>`, value = encoded column data. [26](#0-25)

Each node accepts SQL connections via the **PostgreSQL wire protocol** (`pgwire`). [27](#0-26)

**Simulatable:** For an MVP, implement a minimal SQL parser that translates SELECT/INSERT/UPDATE/DELETE into KV Get/Put/Scan calls. Use the KV encoding scheme described above.

---

## Property 15 — RPC Transport (gRPC)

Nodes communicate via **gRPC** for both internal KV traffic and Raft message delivery. The `pkg/rpc` package handles connections, heartbeats (for clock offset measurement), and TLS. Clock offset monitoring (`pkg/rpc/clock_offset.go`) ensures nodes' clocks stay within the configured `maxOffset`.

**Simulatable:** Use gRPC (even in-process with `bufconn`) between pods/goroutines. This is the easiest part — gRPC works perfectly on localhost with different ports per pod.

---

## Recommended Minimal Re-Implementation Order

For a single-machine k8s simulation (e.g., 3–5 pods, each = 1 node), here is a prioritized order:

```mermaid
graph TD
    "1. MVCC Key-Value Store" --> "2. Hybrid Logical Clock (HLC)"
    "2. Hybrid Logical Clock (HLC)" --> "3. Raft Consensus (1 group per range)"
    "3. Raft Consensus (1 group per range)" --> "4. Range Lease"
    "4. Range Lease" --> "5. Distributed Transactions + Write Intents"
    "5. Distributed Transactions + Write Intents" --> "6. Timestamp Cache"
    "6. Timestamp Cache" --> "7. Gossip + Node Liveness"
    "7. Gossip + Node Liveness" --> "8. Range Split/Merge"
    "8. Range Split/Merge" --> "9. Allocator/Rebalancer"
    "9. Allocator/Rebalancer" --> "10. SQL Layer (optional)"
```

---

## Notes

1. **All of these properties are fully simulatable on a single machine or a local k8s cluster** because CockroachDB itself is designed as a homogeneous binary — "one binary, minimal configuration, no required external dependencies." [28](#0-27)

2. **The hardest parts** to simulate faithfully are: (a) true clock skew between nodes (you can fake it), and (b) the Pebble/RocksDB storage engine (you can substitute with an in-memory sorted map like a B-tree, or use an embedded SQLite/BoltDB).

3. **The Raft implementation** in `pkg/raft` is directly inspired by the etcd/raft library and is self-contained — you can reuse it directly or use `etcd/raft` as the consensus backbone for your own DB. [29](#0-28)

4. **The `pkg/kv/kvserver/asim`** (allocator simulator) directory provides a simulation framework for the allocator, which is a great reference for testing your rebalancing logic without real hardware.

5. The design document at `docs/design.md` is the single best reference document for understanding how all these layers interact. [30](#0-29)

### Citations

**File:** docs/design.md (L1-16)

```markdown
# About

This document is an updated version of the original design documents
by Spencer Kimball from early 2014. It may not always be completely up to date.
For a more approachable explanation of how CockroachDB works, consider reading
the [Architecture docs](https://www.cockroachlabs.com/docs/stable/architecture/overview.html).

# Overview

CockroachDB is a distributed SQL database. The primary design goals
are **scalability**, **strong consistency** and **survivability**
(hence the name). CockroachDB aims to tolerate disk, machine, rack, and
even **datacenter failures** with minimal latency disruption and **no
manual intervention**. CockroachDB nodes are symmetric; a design goal is
**homogeneous deployment** (one binary) with minimal configuration and
no required external dependencies.
```

**File:** docs/design.md (L23-24)

```markdown
**single, monolithic sorted map** from key to value where both keys
and values are byte strings.
```

**File:** docs/design.md (L26-34)

```markdown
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

**File:** docs/design.md (L170-179)

```markdown
Cockroach maintains historical versions of values by storing them with
associated commit timestamps. Reads and scans can specify a snapshot
time to return the most recent writes prior to the snapshot timestamp.
Older versions of values are garbage collected by the system during
compaction according to a user-specified expiration interval. In order
to support long-running scans (e.g. for MapReduce), all versions have a
minimum expiration.

Versioned values are supported via modifications to RocksDB to record
commit timestamps and GC expirations per key.
```

**File:** docs/design.md (L182-202)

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
```

**File:** docs/design.md (L211-220)

```markdown
Both SI and SSI require that the outcome of reads must be preserved, i.e.
a write of a key at a lower timestamp than a previous read must not succeed. To
this end, each range maintains a bounded _in-memory_ cache from key range to
the latest timestamp at which it was read.

Most updates to this _timestamp cache_ correspond to keys being read, though
the timestamp cache also protects the outcome of some writes (notably range
deletions) which consequently must also populate the cache. The cache’s entries
are evicted oldest timestamp first, updating the low water mark of the cache
appropriately.
```

**File:** docs/design.md (L236-258)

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

**File:** docs/design.md (L260-298)

```markdown
**Transaction execution flow**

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
```

**File:** docs/design.md (L301-402)

```markdown
**Conflict Resolution**

Things get more interesting when a reader or writer encounters an intent
record or newly-committed value in a location that it needs to read or
write. This is a conflict, usually causing either of the transactions to
abort or restart depending on the type of conflict.

**_Transaction restart:_**

This is the usual (and more efficient) type of behaviour and is used
except when the transaction was aborted (for instance by another
transaction).
In effect, that reduces to two cases; the first being the one outlined
above: An SSI transaction that finds upon attempting to commit that
its commit timestamp has been pushed. The second case involves a transaction
actively encountering a conflict, that is, one of its readers or writers
encounter data that necessitate conflict resolution
(see transaction interactions below).

When a transaction restarts, it changes its priority and/or moves its
timestamp forward depending on data tied to the conflict, and
begins anew reusing the same txn id. The prior run of the transaction might
have written some write intents, which need to be deleted before the
transaction commits, so as to not be included as part of the transaction.
These stale write intent deletions are done during the reexecution of the
transaction, either implicitly, through writing new intents to
the same keys as part of the reexecution of the transaction, or explicitly,
by cleaning up stale intents that are not part of the reexecution of the
transaction. Since most transactions will end up writing to the same keys,
the explicit cleanup run just before committing the transaction is usually
a NOOP.

**_Transaction abort:_**

This is the case in which a transaction, upon reading its transaction
record, finds that it has been aborted. In this case, the transaction
can not reuse its intents; it returns control to the client before
cleaning them up (other readers and writers would clean up dangling
intents as they encounter them) but will make an effort to clean up
after itself. The next attempt (if applicable) then runs as a new
transaction with **a new txn id**.

**_Transaction interactions:_**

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

**File:** docs/design.md (L579-588)

```markdown
Nodes contain one or more stores. Each store should be placed on a unique disk.
Internally, each store contains a single instance of RocksDB with a block cache
shared amongst all of the stores in a node. And these stores in turn have
a collection of range replicas. More than one replica for a range will never
be placed on the same store or even the same node.

Early on, when a cluster is first initialized, the few default starting ranges
will only have a single replica, but as soon as other nodes are available they
will replicate to them until they've reached their desired replication factor,
the default being 3.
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

**File:** docs/design.md (L607-624)

```markdown
# Rebalancing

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

**File:** docs/design.md (L626-665)

```markdown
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
```

**File:** docs/design.md (L757-769)

```markdown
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

**File:** docs/design.md (L771-798)

```markdown
# Raft - Consistency of Range Replicas

Each range is configured to consist of three or more replicas, as specified by
their ZoneConfig. The replicas in a range maintain their own instance of a
distributed consensus algorithm. We use the [_Raft consensus algorithm_](https://raftconsensus.github.io)
as it is simpler to reason about and includes a reference implementation
covering important details.
[ePaxos](https://www.cs.cmu.edu/~dga/papers/epaxos-sosp2013.pdf) has
promising performance characteristics for WAN-distributed replicas, but
it does not guarantee a consistent ordering between replicas.

Raft elects a relatively long-lived leader which must be involved to
propose commands. It heartbeats followers periodically and keeps their logs
replicated. In the absence of heartbeats, followers become candidates
after randomized election timeouts and proceed to hold new leader
elections. Cockroach weights random timeouts such that the replicas with
shorter round trip times to peers are more likely to hold elections
first (not implemented yet). Only the Raft leader may propose commands;
followers will simply relay commands to the last known leader.

Our Raft implementation was developed together with CoreOS, but adds an extra
layer of optimization to account for the fact that a single Node may have
millions of consensus groups (one for each Range). Areas of optimization
are chiefly coalesced heartbeats (so that the number of nodes dictates the
number of heartbeats as opposed to the much larger number of ranges) and
batch processing of requests.
Future optimizations may include two-phase elections and quiescent ranges
(i.e. stopping traffic completely for inactive ranges).
```

**File:** docs/design.md (L800-844)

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
```

**File:** docs/design.md (L867-896)

```markdown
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

**File:** docs/design.md (L899-931)

```markdown
# Splitting / Merging Ranges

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

**File:** docs/design.md (L978-1035)

```markdown
# Node Allocation (via Gossip)

New nodes must be allocated when a range is split. Instead of requiring
every node to know about the status of all or even a large number
of peer nodes --or-- alternatively requiring a specialized curator or
master with sufficiently global knowledge, we use a gossip protocol to
efficiently communicate only interesting information between all of the
nodes in the cluster. What’s interesting information? One example would
be whether a particular node has a lot of spare capacity. Each node,
when gossiping, compares each topic of gossip to its own state. If its
own state is somehow “more interesting” than the least interesting item
in the topic it’s seen recently, it includes its own state as part of
the next gossip session with a peer node. In this way, a node with
capacity sufficiently in excess of the mean quickly becomes discovered
by the entire cluster. To avoid piling onto outliers, nodes from the
high capacity set are selected at random for allocation.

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

**File:** docs/design.md (L1070-1078)

```markdown
# SQL

Each node in a cluster can accept SQL client connections. CockroachDB
supports the PostgreSQL wire protocol, to enable reuse of native
PostgreSQL client drivers. Connections using SSL and authenticated
using client certificates are supported and even encouraged over
unencrypted (insecure) and password-based connections.

Each connection is associated with a SQL session which holds the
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

**File:** pkg/kv/kvserver/doc.go (L6-19)

```go
/*
Package kvserver provides access to the Store and Range
abstractions. Each Cockroach node handles one or more stores, each of
which multiplexes to one or more ranges, identified by [start, end)
keys. Ranges are contiguous regions of the keyspace. Each range
implements an instance of the Raft consensus algorithm to synchronize
participating range replicas.

Each store is represented by a single engine.Engine instance. The
ranges hosted by a store all have access to the same engine, but write
to only a range-limited keyspace within it. Ranges access the
underlying engine via the MVCC interface, which provides historical
versioned values.
*/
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

**File:** pkg/raft/doc.go (L18-145)

```go
/*
Package raft sends and receives messages in the Protocol Buffer format
defined in the raftpb package.

Raft is a protocol with which a cluster of nodes can maintain a replicated state machine.
The state machine is kept in sync through the use of a replicated log.
For more details on Raft, see "In Search of an Understandable Consensus Algorithm"
(https://raft.github.io/raft.pdf) by Diego Ongaro and John Ousterhout.

# Usage

The primary object in raft is a Node. You either start a Node from scratch
using raft.StartNode or start a Node from some initial state using raft.RestartNode.

To start a node from scratch:

	storage := raft.NewMemoryStorage()
	c := &Config{
	  ID:              0x01,
	  ElectionTick:    10,
	  HeartbeatTick:   1,
	  Storage:         storage,
	  MaxSizePerMsg:   4096,
	  MaxInflightMsgs: 256,
	}
	n := raft.StartNode(c, []raft.Peer{{ID: 0x02}, {ID: 0x03}})

To restart a node from previous state:

	storage := raft.NewMemoryStorage()

	// recover the in-memory storage from persistent
	// snapshot, state and entries.
	storage.ApplySnapshot(snapshot)
	storage.SetHardState(state)
	storage.Append(entries)

	c := &Config{
	  ID:              0x01,
	  ElectionTick:    10,
	  HeartbeatTick:   1,
	  Storage:         storage,
	  MaxSizePerMsg:   4096,
	  MaxInflightMsgs: 256,
	}

	// restart raft without peer information.
	// peer information is already included in the storage.
	n := raft.RestartNode(c)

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

**File:** pkg/raft/doc.go (L259-276)

```go
# Implementation notes

This implementation is up to date with the final Raft thesis
(https://github.com/ongardie/dissertation/blob/master/stanford.pdf), although our
implementation of the membership change protocol differs somewhat from
that described in chapter 4. The key invariant that membership changes
happen one node at a time is preserved, but in our implementation the
membership change takes effect when its entry is applied, not when it
is added to the log (so the entry is committed under the old
membership instead of the new). This is equivalent in terms of safety,
since the old and new configurations are guaranteed to overlap.

To ensure that we do not attempt to commit two membership changes at
once by matching log positions (which would be unsafe since they
should have different quorum requirements), we simply disallow any
proposed membership change while any uncommitted change appears in
the leader's log.

```
