# Building DucklingDB: Gossip Protocol — How Nodes Discover Each Other

*Part 5 of the Networking & Cluster Discovery series (M3)*

---

## Where we are

Steps 1–4 gave us the ability for two nodes to talk directly: proto messages, gRPC transport, a Node skeleton, and a Batch service that executes KV operations over the wire.

But there's a problem. When node B wants to write to node A, it calls `GRPCDialNode("localhost:26257")`. That hardcoded address came from... where? Somebody typed it. What happens when node C joins? Or when node A restarts on a different port? Right now, there is no mechanism for nodes to discover each other.

This post covers how we solve that with a **gossip protocol** — a decentralized mechanism where nodes share metadata with their neighbors, and information ripples through the cluster until everyone knows about everyone.

---

## The fundamental problem: who knows about whom?

Consider a 5-node cluster. Each node needs to know:
- The address of every other node (to dial gRPC connections)
- Each node's capacity (for load balancing in M4)
- Whether each node is alive (for failure detection in Step 6)

Three approaches exist:

### Option A: Central registry (ZooKeeper / etcd)

```
     ┌──────────┐
     │ Registry │
     └────┬─────┘
    ┌─────┼─────┐
    ▼     ▼     ▼
  Node1 Node2 Node3
```

Every node registers itself and subscribes to changes. Simple to reason about. But the registry is a single point of failure — if it goes down, no node can discover new members. You've added an external dependency to solve a problem that the database itself should handle.

CockroachDB explicitly avoids this. The design philosophy: **the database should be self-contained** — no ZooKeeper, no etcd, no external coordinator.

### Option B: Raft-based membership

Use the consensus protocol (which we'll build in M4) to maintain a replicated membership log. Every join/leave goes through Raft. This gives a strongly consistent view of the cluster, but Raft itself needs to know the members to form a quorum — a chicken-and-egg problem. You need discovery to bootstrap Raft, and Raft to do discovery.

### Option C: Gossip

```
  Node1 ◄──► Node2
    ▲          ▲
    │          │
    ▼          ▼
  Node3 ◄──► Node4
               ▲
               │
               ▼
             Node5
```

Each node talks to a small set of peers (typically 3). When node 5 joins and tells node 4 about itself, node 4 tells nodes 2 and 3 in the next gossip round, and by the round after that, everyone knows about node 5. No central authority, no consensus needed, no external dependencies.

The tradeoff: gossip is **eventually consistent**. After node 5 joins, there's a brief window where nodes 1 and 3 don't know about it yet. For metadata like node addresses and capacity, this is fine — stale data for a few seconds doesn't break correctness. (Range metadata and transaction state, where consistency matters, go through Raft in M4.)

CockroachDB uses gossip for exactly this class of data. DucklingDB follows suit.

---

## How gossip works: the InfoStore

The core data structure is the **InfoStore** — a key-value map where each entry is a piece of gossip:

```go
type Info struct {
    Key       string
    Value     []byte
    OrigStamp int64   // monotonic sequence number from the originating node
    NodeID    int32   // which node created this info
    TTL       time.Duration
}

type InfoStore struct {
    infos     map[string]*Info
    seqGen    atomic.Int64    // lock-free sequence number generator
    highWater map[int32]int64 // nodeID → highest seq we've seen from them
}
```

The **highWater** map is the key insight. It tracks, for every originating node, the highest sequence number we've seen. This enables **delta exchange**: when two nodes gossip, instead of sending their entire state, they compare high-water stamps and only send items the other hasn't seen yet.

### Trace: delta exchange between two nodes

```
Node A's InfoStore:
  "node-desc:1" → {seq: 1, from: node 1}   ← node 1's descriptor
  "node-desc:2" → {seq: 3, from: node 2}   ← node 2's descriptor
  "node-desc:3" → {seq: 5, from: node 3}   ← node 3's descriptor (just received)

Node A's highWater: {1: 1, 2: 3, 3: 5}

Node B's highWater: {1: 1, 2: 3}
  (B hasn't heard about node 3 yet)
```

When A and B gossip:

1. **B sends its highWater** to A: `{1: 1, 2: 3}`
2. **A computes the delta**: for each info in A's store, is it newer than what B has seen?
   - `"node-desc:1"`: seq=1, from node 1 → B's highWater[1]=1 → **not fresh**, skip
   - `"node-desc:2"`: seq=3, from node 2 → B's highWater[2]=3 → **not fresh**, skip
   - `"node-desc:3"`: seq=5, from node 3 → B has no entry for node 3 → **fresh**, include
3. **A sends delta**: `{"node-desc:3": info}` — one item instead of three
4. **B merges the delta** and updates its highWater: `{1: 1, 2: 3, 3: 5}`

Next time A and B gossip, the delta is empty — they're fully synchronized. Information only flows where it's needed.

### Why sequence numbers, not timestamps?

Using wall-clock timestamps would tie freshness to clock accuracy. If node 3's clock is 2 seconds behind, its gossip might be incorrectly considered "stale" by a node with a faster clock. Monotonic sequence numbers avoid this entirely — they only ever increase, regardless of wall-clock drift. CockroachDB uses `monotonicUnixNano()` for this, which ratchets forward to guarantee monotonicity even if the wall clock jumps backward.

---

## The gossip network: peers and fanout

Each node doesn't gossip with every other node — that would be O(N²) connections. Instead, each node maintains a small set of **peers** (typically 3) and gossips with them on a fixed interval (e.g., every 1 second).

```go
type Gossip struct {
    nodeID   int32
    addr     string
    store    *InfoStore
    peers    map[string]struct{}  // address → presence
    interval time.Duration        // default: 1s
}
```

### How information propagates

With 3 peers per node and a 1-second interval:

```
Round 0: Node 1 learns info X
Round 1: Node 1 tells its 3 peers → 3 nodes know
Round 2: Those 3 nodes each tell their 3 peers → up to 9 more nodes know
Round 3: → up to 27 more nodes
...
```

This is exponential growth — **O(log N) rounds** for full convergence. In a 100-node cluster, that's about 5 rounds (5 seconds). In a 1000-node cluster, about 7 rounds.

### Peer selection matters

If every node randomly picked 3 peers, some nodes might end up in isolated clusters that gossip mostly with each other. CockroachDB addresses this by preferring peers whose own peer sets have **minimal overlap** with ours — maximizing how many distinct nodes we indirectly reach. In DucklingDB, we start simple with the seed addresses provided at join time, and add peers as we discover new nodes via gossip itself.

---

## The streaming RPC: bidirectional gossip

CockroachDB implements gossip as a **bidirectional streaming RPC**:

```proto
service Gossip {
  rpc Gossip(stream GossipMessage) returns (stream GossipMessage) {}
}

message Info {
  string key = 1;
  bytes value = 2;
  int64 orig_stamp = 3;
  int32 node_id = 4;
  int64 ttl_seconds = 5;
}

message GossipMessage {
  int32 node_id = 1;
  string addr = 2;
  map<string, Info> delta = 3;       // key → info (only fresh items)
  map<int32, int64> high_water = 4;  // nodeID → highest seq seen from that node
}
```

The server-side `Gossip()` handler loops indefinitely, reading messages from any peer that opens a stream. The client-side `gossipWithPeer()` opens a fresh stream each round, sends one `GossipMessage`, closes the send side, reads one response, and exits. The underlying TCP connection is reused across rounds (gRPC multiplexes over HTTP/2), so there is no reconnect cost — only the stream lifecycle is per-round. The delta is often empty after the first few rounds, making subsequent exchanges nearly free.

### The gossip round

```
Node A (client)                         Node B (server)
──────────────                          ──────────────
Opens bidirectional stream

GossipMessage{
  node_id: 1,
  addr: "host-a:26257",
  high_water: {1: 5, 2: 3},
  delta: {new items A has}
}  ──────────────────────────────────▸
                                        Merges A's delta into own store
                                        Computes delta for A using A's high_water

                  ◂──────────────────── GossipMessage{
                                          node_id: 2,
                                          addr: "host-b:26257",
                                          high_water: {1: 5, 2: 3, 3: 7},
                                          delta: {items A hasn't seen}
                                        }

Merges B's delta into own store
Updates highWater for node 3: 7

... (1 second later, next round) ...
```

After one exchange, both nodes are synchronized. The delta shrinks to zero on the next round (unless new information appeared). This is the **anti-entropy** property of gossip: repeated exchanges drive all nodes toward the same state.

---

## What gets gossiped

Not everything belongs in gossip. Only **small, eventually-consistent metadata** that every node benefits from knowing:

| Key pattern | Value | Who writes it | Why |
|---|---|---|---|
| `node-desc:<nodeID>` | `NodeDescriptor` (address, attrs) | Each node for itself | So every node knows how to reach every other node |
| `store-desc:<storeID>` | `StoreDescriptor` (capacity, range count) | Each node for its stores | For the allocator to balance ranges (M4) |
| `node-liveness:<nodeID>` | `Liveness` (epoch, expiration) | Each node for itself | So all nodes can detect failures (Step 6) |

```go
const (
    KeyNodeDescPrefix      = "node-desc:"
    KeyStoreDescPrefix     = "store-desc:"
    KeyNodeLivenessPrefix  = "node-liveness:"
)
```

What does **not** go through gossip:
- **Range metadata** (which node owns which key range) — goes through Raft in M4 for strong consistency
- **Transaction records** — stored in the KV layer, accessed on demand
- **Actual KV data** — transferred via BatchRequest RPCs

The rule of thumb: if stale data for 5 seconds doesn't break correctness, it can be gossiped. If it must be immediately consistent, it needs consensus.

---

## Callbacks: reacting to gossip

Raw gossip data is useless unless something acts on it. The InfoStore supports **callbacks** — functions that fire when gossip matching a key pattern arrives:

```go
gossip.RegisterCallback(gossip.KeyNodeDescPrefix, func(key string, val []byte) {
    var desc proto.NodeDescriptor
    proto.Unmarshal(val, &desc)
    // Update connection pool, routing table, etc.
})
```

Matching is by key **prefix** — any key that starts with the registered prefix triggers all callbacks for that prefix. There are no wildcards; the check is simply `key[:len(prefix)] == prefix`.

This is how CockroachDB wires the pieces together:
- When a new `node-desc` arrives → the connection pool dials the new node
- When a `node-liveness` changes → the lease system checks if affected leases are still valid
- When a `store-desc` updates → the allocator reconsiders replica placement

The callback model keeps the gossip subsystem generic. It doesn't know about connections, leases, or allocation — it just stores data and notifies listeners.

---

## Bootstrap: the seed problem

Gossip is peer-to-peer, but the very first exchange needs a starting point. When a node starts, it knows only the **seed addresses** provided on the command line:

```
ducklingdb start --join=host-a:26257,host-b:26257
```

The bootstrap sequence:

1. **First node** (`--join` is empty): bootstrap a new cluster. Assign itself NodeID=1, generate a ClusterID. Start gossiping with no peers — it gossips its own descriptor into the store, waiting for others.

2. **Subsequent node** (`--join` is non-empty): connect to a seed address, initiate a gossip exchange. Through that single exchange, learn about the ClusterID, get assigned a NodeID, and discover other nodes. From here, normal gossip takes over — the new node connects to additional peers and propagates its own descriptor.

3. **Restart** (has persisted state): read NodeID and ClusterID from the engine. Reconnect to known peers from the last gossip state, or fall back to seed addresses if the cached peers are unreachable.

The seed addresses don't need to be all nodes — even one reachable seed is enough, because gossip will discover the rest.

---

## Design choices & alternatives

### Why a bidirectional stream instead of unary RPCs?

A unary RPC per gossip round would work. But it means opening and closing a connection (or at least a request/response cycle) every second per peer. A bidirectional stream stays open — both sides push data whenever they have it. CockroachDB uses this model. For DucklingDB, we start with the streaming approach to match CRDB's architecture, since it also handles backpressure naturally (if one side is slow, the stream buffers).

### Why 3 peers instead of N-1?

With N-1 peers (full mesh), every node talks to every other node directly. Convergence is instant (1 round), but connection count is O(N²) — a 100-node cluster would have 4,950 gossip streams. With 3 peers, connection count is O(N) and convergence is O(log N) — a much better tradeoff for clusters larger than ~10 nodes.

### Why not use Raft for membership?

Raft gives a strongly consistent membership view, but has two problems:
1. **Chicken-and-egg**: Raft needs to know its members to form a quorum. You need discovery to bootstrap Raft, meaning gossip (or equivalent) is needed anyway.
2. **Overhead**: Every membership change (join, leave, capacity update) requires a Raft proposal, leader election latency, and log replication. Gossip propagates the same information in O(log N) rounds with zero coordination.

CockroachDB uses Raft for data that must be strongly consistent (range metadata, transaction records). Gossip handles everything else.

### Why sequence numbers and not vector clocks?

Vector clocks track causality across all nodes — each entry is a vector of N counters. For gossip, we don't need full causal ordering. We only need to answer: "has this peer seen this particular item?" High-water stamps per originating node are sufficient and much cheaper than maintaining full vector clocks. This is CockroachDB's approach.

### Why TTL on gossip entries?

A node might crash permanently. Without TTL, its gossip entries (node descriptor, capacity) would persist in other nodes' InfoStores forever — ghost entries for a node that no longer exists. TTL ensures stale entries expire. When a node's liveness record (Step 6) expires, its gossip entries eventually follow, and the cluster converges on the correct membership.

---

## Takeaways

1. **Delta exchange with high-water stamps** — the core efficiency mechanism. Nodes only send items the other hasn't seen, identified by per-origin sequence numbers. This keeps gossip overhead constant even as the cluster grows.

2. **O(log N) convergence with 3 peers** — exponential fanout means a 100-node cluster converges in ~5 seconds with 1-second intervals. No coordination, no leader, no bottleneck.

3. **Gossip for eventually-consistent metadata only** — node addresses, capacity, liveness. Anything requiring strong consistency goes through Raft (M4). This clean split is a key CockroachDB design principle.

4. **Callbacks decouple gossip from consumers** — the gossip subsystem is generic. It stores key-value pairs and notifies listeners on changes. Consumers (connection pool, allocator, liveness) register callbacks for the keys they care about.

5. **Seed addresses bootstrap, gossip sustains** — you need one reachable seed to join. From there, gossip discovers the entire cluster topology and maintains it as nodes join, leave, and restart.

With gossip in place, every node can discover every other node and propagate cluster-state changes without any central coordinator. Step 6 (Node Liveness) builds directly on top: liveness records are gossip entries, and the `IsLive` check reads from the gossip-populated cache rather than making a live RPC.
