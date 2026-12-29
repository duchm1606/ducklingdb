# M3 — Networking & Cluster Discovery: Implementation Roadmap

Step-by-step guide for building DucklingDB's networking layer. This sits on top of the M1 storage foundation and M2 transaction layer, enabling multiple DucklingDB processes to discover each other, exchange metadata, and send/receive KV operations over the network.

---

## How to Read This Document

Each step has:
- **Builds on** — prerequisite steps
- **SCOPE.md** — which feature IDs are covered
- **Concept** — the idea behind the component (why it exists)
- **What we build** — concrete types and functions
- **Files** — what to create in `internal/`
- **Verify** — how to prove the step works before moving on

> **Convention**: Same as M1/M2 — we study CockroachDB's approach, understand the design, then write our own implementation following DucklingDB's package layout.

---

## Package Layout (target state after M3)

```
internal/
├── proto/
│   ├── api.proto              # KV request/response + batch (Step 1)
│   ├── metadata.proto         # Node/store descriptors (Step 1)
│   ├── data.proto             # Timestamp, TxnMeta for wire format (Step 1)
│   ├── service.proto          # gRPC service definitions (Step 2)
│   ├── convert.go             # Proto ↔ Go type converters (Step 1)
│   └── *.pb.go                # Generated code
├── rpc/
│   ├── context.go             # Connection pool + dial logic (Step 2)
│   ├── server.go              # gRPC server wrapper (Step 2)
│   ├── heartbeat.go           # Ping/pong + clock offset (Steps 2, 8)
│   └── rpc_test.go
├── server/
│   ├── node.go                # Node struct — owns engine, clock, RPC (Step 3)
│   ├── init.go                # Bootstrap + join logic (Step 7)
│   └── server_test.go
├── gossip/
│   ├── gossip.go              # Main Gossip struct + peer management (Step 5)
│   ├── infostore.go           # Info store with sequence numbers (Step 5)
│   ├── keys.go                # Well-known gossip key prefixes (Step 5)
│   └── gossip_test.go
├── kv/
│   ├── kvserver/
│   │   ├── batch.go           # BatchRequest routing (Step 4)
│   │   └── liveness/
│   │       ├── liveness.go    # Node liveness records (Step 6)
│   │       └── liveness_test.go
│   ├── tscache/               # (M2 — unchanged)
│   └── txn/                   # (M2 — unchanged)
├── storage/                   # (M1 — unchanged)
└── util/
    └── hlc/                   # (M1 — unchanged)
```

---

## Dependency Graph

```
Step 1 (Protobuf Definitions)
  └─▸ Step 2 (gRPC Server & Client)
        └─▸ Step 3 (Node Identity & Server Skeleton)
              └─▸ Step 4 (KV Batch Service)
              └─▸ Step 5 (Gossip Protocol)
                    └─▸ Step 6 (Node Liveness)
                          └─▸ Step 7 (Bootstrap & Join)

Step 8 (Clock Offset + Integration Tests + Blog) — after all above
```

---

## Step 1 — Protobuf Message Definitions

| | |
|---|---|
| **Builds on** | M1 (MVCC types), M2 (Transaction types) |
| **SCOPE.md** | M3.1, M3.4 |

### Concept

In CockroachDB, **every** inter-node message is defined as a Protocol Buffer. Protos serve as the contract between nodes — they define exactly what bytes go on the wire. This is fundamental: two nodes running different code versions can still communicate as long as they agree on the proto schema.

CockroachDB organizes its protos in `pkg/roachpb/`:
- `api.proto` — every KV operation (GetRequest/GetResponse, PutRequest/PutResponse, etc.) plus `BatchRequest`/`BatchResponse` that wraps them
- `metadata.proto` — node descriptors, store descriptors, range descriptors
- `data.proto` — timestamps, transaction metadata, values

The **BatchRequest** pattern is critical: instead of one RPC per KV operation, a client bundles multiple operations into a single batch. The server executes them and returns a `BatchResponse` with results in the same order. This dramatically reduces network round trips.

### What we build

```proto
// internal/roachpb/data.proto

message Timestamp {
  int64 wall_time = 1;
  int32 logical = 2;
}

message TxnMeta {
  bytes id = 1;                    // TxnID (16 bytes)
  Timestamp read_timestamp = 2;
  Timestamp write_timestamp = 3;
  Timestamp max_timestamp = 4;
  int32 priority = 5;
  int32 isolation = 6;            // 0=SSI, 1=SI
  int32 status = 7;               // 0=PENDING, 1=COMMITTED, 2=ABORTED
}

message Value {
  bytes raw_bytes = 1;
  Timestamp timestamp = 2;
}
```

```proto
// internal/roachpb/api.proto

message Header {
  Timestamp timestamp = 1;
  TxnMeta txn = 2;               // optional: if inside a transaction
}

message GetRequest {
  bytes key = 1;
}
message GetResponse {
  Value value = 1;
}

message PutRequest {
  bytes key = 1;
  Value value = 2;
}
message PutResponse {}

message DeleteRequest {
  bytes key = 1;
}
message DeleteResponse {}

message ScanRequest {
  bytes start_key = 1;
  bytes end_key = 2;
  int64 max_keys = 3;
}
message ScanResponse {
  repeated KeyValue rows = 1;
}

message KeyValue {
  bytes key = 1;
  Value value = 2;
}

// Union wrapper — each request in a batch is one of these
message RequestUnion {
  oneof value {
    GetRequest get = 1;
    PutRequest put = 2;
    DeleteRequest delete = 3;
    ScanRequest scan = 4;
  }
}

message ResponseUnion {
  oneof value {
    GetResponse get = 1;
    PutResponse put = 2;
    DeleteResponse delete = 3;
    ScanResponse scan = 4;
  }
}

message BatchRequest {
  Header header = 1;
  repeated RequestUnion requests = 2;
}

message BatchResponse {
  repeated ResponseUnion responses = 1;
  Error error = 2;
}

message Error {
  string message = 1;
}
```

```proto
// internal/roachpb/metadata.proto

message NodeDescriptor {
  int32 node_id = 1;
  string address = 2;             // "host:port"
  map<string, string> attrs = 3;  // arbitrary attributes (locality, etc.)
}

message StoreDescriptor {
  int32 store_id = 1;
  int32 node_id = 2;
  StoreCapacity capacity = 3;
}

message StoreCapacity {
  int64 total_bytes = 1;
  int64 used_bytes = 2;
  int32 range_count = 3;
}
```

**Files**: `internal/roachpb/data.proto`, `internal/roachpb/api.proto`, `internal/roachpb/metadata.proto`, `Makefile` (proto generation target)

**Verify**:
- `protoc` compiles all `.proto` files without errors
- Generated Go code builds (`go build ./internal/roachpb/...`)
- Round-trip: create a `BatchRequest` in Go, marshal to bytes, unmarshal back, verify equality

---

## Step 2 — gRPC Server & Client

| | |
|---|---|
| **Builds on** | Step 1 |
| **SCOPE.md** | M3.2, M3.3 |

### Concept

Every CockroachDB node runs a **gRPC server** that other nodes (and clients) connect to. The server exposes services for KV operations, Raft message transport, and heartbeats. The **client** side manages a pool of persistent connections — when node A needs to talk to node B, it reuses an existing connection or dials a new one.

In CockroachDB, `pkg/rpc/context.go` is the hub: it manages TLS, connection caching, and heartbeating. For DucklingDB, we skip TLS but keep the essential pattern:

1. **Server**: wraps `grpc.Server`, listens on a port, registers services
2. **Client context**: caches `*grpc.ClientConn` per address, lazy-dials on first use
3. **Heartbeat**: a lightweight ping/pong RPC that runs on every connection to verify liveness and exchange timestamps

The heartbeat is more than just "are you alive?" — it also carries the sender's HLC timestamp, which the receiver uses to track clock offsets between nodes.

### What we build

```proto
// internal/roachpb/service.proto

service Internal {
  rpc Batch(BatchRequest) returns (BatchResponse) {}
  rpc Heartbeat(PingRequest) returns (PingResponse) {}
}

message PingRequest {
  int32 node_id = 1;
  Timestamp server_time = 2;     // sender's HLC timestamp
}

message PingResponse {
  int32 node_id = 1;
  Timestamp server_time = 2;     // responder's HLC timestamp
}
```

```go
// internal/rpc/server.go

type Server struct {
    grpcServer *grpc.Server
    listener   net.Listener
    addr       string
}

func NewServer(addr string) (*Server, error)
func (s *Server) RegisterService(desc *grpc.ServiceDesc, impl interface{})
func (s *Server) Start() error    // non-blocking, starts listener goroutine
func (s *Server) Stop()
func (s *Server) Addr() string    // returns actual listen address (useful for :0)
```

```go
// internal/rpc/context.go

type Context struct {
    mu    sync.Mutex
    conns map[string]*grpc.ClientConn  // addr → conn
    opts  []grpc.DialOption
}

func NewContext() *Context
func (ctx *Context) GRPCDialNode(addr string) (*grpc.ClientConn, error)
func (ctx *Context) Close()
```

```go
// internal/rpc/heartbeat.go

type HeartbeatService struct {
    clock  *hlc.Clock
    nodeID int32
}

func NewHeartbeatService(clock *hlc.Clock, nodeID int32) *HeartbeatService
func (h *HeartbeatService) Ping(ctx context.Context, req *PingRequest) (*PingResponse, error)
```

**Files**: `internal/roachpb/service.proto`, `internal/rpc/server.go`, `internal/rpc/context.go`, `internal/rpc/heartbeat.go`, `internal/rpc/rpc_test.go`

**Verify**:
- Start a gRPC server on `:0`, dial it from a client, send a Heartbeat ping → get a pong with the server's timestamp
- Connection pool: two calls to `GRPCDialNode("addr")` return the same connection (cached)
- Server.Stop() shuts down cleanly

---

## Step 3 — Node Identity & Server Skeleton

| | |
|---|---|
| **Builds on** | Step 2 |
| **SCOPE.md** | M3.5 |

### Concept

In CockroachDB, each node has a globally unique **NodeID** (an incrementing integer starting at 1). The first node to bootstrap the cluster gets NodeID=1 and acts as the ID generator for all subsequent nodes. When a new node joins, it contacts an existing node and gets assigned the next available ID.

The NodeID is stored durably — the node remembers its ID across restarts. Along with the ID, each node maintains a **NodeDescriptor** that includes its address and attributes (like locality labels).

The **Node** struct is the top-level object that owns everything: the storage engine, the HLC clock, the RPC server, and eventually the gossip and liveness subsystems. In CockroachDB this is `pkg/server/node.go`.

### What we build

```go
// internal/server/node.go

type NodeID int32

type Node struct {
    id         NodeID
    desc       roachpb.NodeDescriptor
    engine     storage.Engine
    clock      *hlc.Clock
    rpcServer  *rpc.Server
    rpcContext *rpc.Context
    gossip     *gossip.Gossip       // wired in Step 5
    liveness   *liveness.NodeLiveness // wired in Step 6
    stopper    *Stopper              // graceful shutdown coordinator
}

func NewNode(cfg NodeConfig) (*Node, error)
func (n *Node) Start() error
func (n *Node) Stop()
func (n *Node) NodeID() NodeID
func (n *Node) Descriptor() roachpb.NodeDescriptor
```

```go
// internal/server/node.go

type NodeConfig struct {
    Addr       string          // listen address (e.g., ":26257")
    DataDir    string          // engine storage directory
    JoinAddrs  []string        // seed addresses for joining an existing cluster
    MaxOffset  time.Duration   // HLC max clock offset (default: 500ms)
}
```

```go
// internal/server/stopper.go

// Stopper coordinates graceful shutdown of background goroutines.
type Stopper struct {
    mu      sync.Mutex
    wg      sync.WaitGroup
    stopped chan struct{}
}

func NewStopper() *Stopper
func (s *Stopper) RunWorker(f func())     // launch a managed goroutine
func (s *Stopper) ShouldStop() <-chan struct{}  // signals shutdown
func (s *Stopper) Stop()                  // triggers shutdown, waits for workers
```

**Files**: `internal/server/node.go`, `internal/server/stopper.go`, `internal/server/node_test.go`

**Verify**:
- Create a Node with config → engine opens, RPC server starts, node has a valid descriptor
- Stopper: launch 3 workers, call Stop(), all workers exit cleanly
- Node.Stop() shuts down RPC server and closes engine

---

## Step 4 — KV Batch Service

| | |
|---|---|
| **Builds on** | Steps 1–3 |
| **SCOPE.md** | M3.4 |

### Concept

The **Batch service** is the primary RPC endpoint for all KV operations. In CockroachDB, a client never sends individual Get/Put/Delete RPCs — everything goes through `BatchRequest`. The server unpacks the batch, executes each operation against the local engine, and packs the results into a `BatchResponse`.

This is the moment the two halves connect: the network layer (Steps 1–3) meets the storage layer (M1/M2). A remote node can now read and write data on this node over the network.

For now, all operations go to a single local engine (no ranges yet — that's M4). The batch handler is a straight loop: for each request in the batch, execute the corresponding MVCC operation and collect the response.

### What we build

```go
// internal/kv/kvserver/batch.go

type BatchHandler struct {
    engine storage.Engine
    clock  *hlc.Clock
}

func NewBatchHandler(engine storage.Engine, clock *hlc.Clock) *BatchHandler

// Batch implements the Internal.Batch gRPC method.
func (bh *BatchHandler) Batch(ctx context.Context, req *roachpb.BatchRequest) (*roachpb.BatchResponse, error)

// executeSingle dispatches one request to the appropriate MVCC operation.
func (bh *BatchHandler) executeSingle(header *roachpb.Header, req *roachpb.RequestUnion) (*roachpb.ResponseUnion, error)
```

The handler is registered on the Node's gRPC server. A client can now do:

```go
conn, _ := rpcCtx.GRPCDialNode("localhost:26257")
client := roachpb.NewInternalClient(conn)
resp, _ := client.Batch(ctx, &roachpb.BatchRequest{
    Header: &roachpb.Header{Timestamp: ts},
    Requests: []*roachpb.RequestUnion{
        {Value: &roachpb.RequestUnion_Put{Put: &roachpb.PutRequest{Key: []byte("hello"), ...}}},
        {Value: &roachpb.RequestUnion_Get{Get: &roachpb.GetRequest{Key: []byte("hello")}}},
    },
})
// resp.Responses[0] is PutResponse, resp.Responses[1] is GetResponse with the value
```

**Files**: `internal/kv/kvserver/batch.go`, `internal/kv/kvserver/batch_test.go`

**Verify**:
- Start two nodes (A and B). Put a key on node A via BatchRequest from node B → key is readable on node A
- Batch with Get+Put+Delete+Scan → all execute correctly, responses in order
- Invalid request → error returned in BatchResponse, not a gRPC error
- Empty batch → empty response (no error)

---

## Step 5 — Gossip Protocol

| | |
|---|---|
| **Builds on** | Steps 2–3 |
| **SCOPE.md** | M3.6, M3.7 |

### Concept

In a distributed system, no single node knows the full picture. But every node needs to know *something* about every other node — at minimum, "who exists and how do I reach them?" CockroachDB solves this with a **gossip protocol**: nodes periodically exchange small pieces of metadata, and information propagates through the cluster like a rumor spreading through a crowd.

CockroachDB's gossip has three key design choices:

1. **Info store with sequence numbers**: Each piece of gossip (called an "info") has a unique key (e.g., `node:5:desc`), a value (serialized protobuf), and a monotonically increasing sequence number. When two nodes gossip, they compare sequence numbers and only send items the other hasn't seen yet — **delta updates**, not full state.

2. **Peer selection for maximum fanout**: Each node maintains a small set of gossip peers (typically 3). Instead of picking peers randomly, nodes prefer peers whose own peer sets have minimal overlap with theirs. This maximizes how fast information spreads through the cluster.

3. **Convergence guarantee**: With N nodes and 3 peers each, gossip converges in O(log N) rounds. For a 100-node cluster with a 1-second gossip interval, full propagation takes ~7 seconds.

### What we build

```proto
// Additions to service.proto

service Gossip {
  rpc Gossip(stream GossipMessage) returns (stream GossipMessage) {}
}

message Info {
  string key = 1;
  bytes value = 2;
  int64 orig_stamp = 3;       // sequence number from the originating node
  int32 node_id = 4;          // which node originated this info
  int64 ttl_seconds = 5;      // time-to-live (0 = no expiry)
}

message GossipMessage {
  int32 node_id = 1;
  string addr = 2;
  map<string, Info> delta = 3;    // key → info (only items peer hasn't seen)
  map<string, int64> high_water = 4;  // node_id → highest seq seen (for delta calc)
}
```

```go
// internal/gossip/infostore.go

type InfoStore struct {
    mu        sync.RWMutex
    infos     map[string]*Info         // key → info
    seqGen    int64                    // local sequence number generator
    highWater map[int32]int64          // nodeID → highest seq we've seen from them
    callbacks map[string][]func(*Info) // key pattern → notification callbacks
}

func NewInfoStore() *InfoStore
func (is *InfoStore) AddInfo(key string, val []byte, ttl time.Duration, nodeID int32) error
func (is *InfoStore) GetInfo(key string) (*Info, error)
func (is *InfoStore) Delta(highWater map[string]int64) map[string]*Info  // compute delta for peer
func (is *InfoStore) RegisterCallback(keyPattern string, fn func(*Info))
```

```go
// internal/gossip/gossip.go

type Gossip struct {
    nodeID    int32
    addr      string
    store     *InfoStore
    mu        sync.RWMutex
    peers     map[string]*peer        // addr → peer state
    maxPeers  int                     // target peer count (default: 3)
    rpcCtx    *rpc.Context
    stopper   *server.Stopper
    interval  time.Duration           // gossip round interval (default: 1s)
}

func New(nodeID int32, addr string, rpcCtx *rpc.Context, stopper *server.Stopper) *Gossip
func (g *Gossip) Start()
func (g *Gossip) AddInfo(key string, val []byte, ttl time.Duration) error
func (g *Gossip) GetInfo(key string) (*Info, error)
func (g *Gossip) GetInfoProto(key string, msg proto.Message) error  // unmarshal into proto
func (g *Gossip) RegisterCallback(keyPattern string, fn func(string, []byte))
func (g *Gossip) AddPeer(addr string)                               // seed a peer address
```

```go
// internal/gossip/keys.go

const (
    KeyNodeDescPrefix  = "node-desc:"     // + nodeID → NodeDescriptor
    KeyStoreDescPrefix = "store-desc:"    // + storeID → StoreDescriptor
    KeyNodeLiveness    = "node-liveness:" // + nodeID → Liveness record
)

func MakeNodeDescKey(nodeID int32) string
func MakeStoreDescKey(storeID int32) string
func MakeNodeLivenessKey(nodeID int32) string
```

**Files**: `internal/gossip/gossip.go`, `internal/gossip/infostore.go`, `internal/gossip/keys.go`, `internal/gossip/gossip_test.go`

**Verify**:
- InfoStore: add info, get info, verify round-trip
- InfoStore: delta computation — node A has seq 1–5, node B requests delta from seq 3 → gets items 4–5 only
- Gossip: start two nodes, add info on node A → within 2 gossip rounds, node B has it
- Gossip: 3-node chain (A↔B↔C, A doesn't directly know C) → info from A reaches C via B
- Callbacks: register callback for `node-desc:*` → fires when a new node descriptor is received

---

## Step 6 — Node Liveness

| | |
|---|---|
| **Builds on** | Step 5 |
| **SCOPE.md** | M3.8 |

### Concept

How does a cluster know whether a node is alive or dead? CockroachDB uses a **heartbeat-based liveness system**. Each node periodically writes a **liveness record** — an MVCC inline value containing an epoch number and an expiration timestamp. As long as the node keeps refreshing this record before it expires, it's considered alive.

The liveness record is stored in the KV store itself (at a well-known key like `\x00liveness-<nodeID>`), making it durable and accessible to all nodes. The gossip system propagates liveness state so nodes can quickly learn about failures without polling the KV store directly.

Key design choice: **epoch-based liveness**. Each time a node restarts, it increments its epoch. This allows other nodes to distinguish between "the node restarted" (epoch changed) and "the node temporarily lost connectivity" (epoch unchanged but expiration lapsed). This distinction matters for range leases in M4 — a lease is valid only for a specific liveness epoch.

If a node's liveness expires:
- Other nodes mark it as dead
- In M4, ranges with replicas on the dead node will be up-replicated to healthy nodes
- Dead node's transaction heartbeats also stop, allowing its in-flight transactions to be cleaned up

### What we build

```go
// internal/kv/kvserver/liveness/liveness.go

type Liveness struct {
    NodeID     int32
    Epoch      int64
    Expiration hlc.Timestamp
}

type NodeLiveness struct {
    nodeID      int32
    engine      storage.Engine
    clock       *hlc.Clock
    gossip      *gossip.Gossip
    stopper     *server.Stopper
    mu          sync.Mutex
    self        Liveness            // this node's current liveness
    others      map[int32]Liveness  // cached liveness of other nodes
    interval    time.Duration       // heartbeat interval (default: 1s)
    livenessThreshold time.Duration // expiration = now + threshold (default: 5s)
}

func New(nodeID int32, engine storage.Engine, clock *hlc.Clock,
    gossip *gossip.Gossip, stopper *server.Stopper) *NodeLiveness
func (nl *NodeLiveness) Start()
func (nl *NodeLiveness) Heartbeat() error               // refresh own liveness
func (nl *NodeLiveness) IsLive(nodeID int32) bool        // check if a node is alive
func (nl *NodeLiveness) GetLiveness(nodeID int32) (Liveness, error)

// livenessKey returns the engine key for a node's liveness record.
// Format: \x00liveness-<nodeID>
func livenessKey(nodeID int32) []byte
```

**Files**: `internal/kv/kvserver/liveness/liveness.go`, `internal/kv/kvserver/liveness/liveness_test.go`

**Verify**:
- Node heartbeats → liveness record written to engine with correct expiration
- `IsLive(nodeID)` returns true when heartbeat is fresh, false after expiration passes
- Epoch increments on restart (write new liveness with epoch+1)
- Gossip propagation: node A heartbeats → node B sees updated liveness via gossip callback

---

## Step 7 — Bootstrap & Join

| | |
|---|---|
| **Builds on** | Steps 3–6 |
| **SCOPE.md** | M3.9 |

### Concept

How does a cluster come into existence? And how does a new node join one?

**Bootstrap** (first node ever): Node 1 starts with no existing cluster. It assigns itself NodeID=1, initializes the cluster ID (a random UUID), writes its node descriptor and liveness record, and begins gossiping. It's both the seed and the first member.

**Join** (subsequent nodes): A new node starts with one or more **seed addresses** — known addresses of existing cluster members. It connects to a seed, performs a gossip exchange, and learns about the cluster: the cluster ID, other nodes, and gets assigned a new NodeID. From this point it participates in gossip normally and discovers the full cluster topology.

In CockroachDB, the bootstrap and join logic lives in `pkg/server/init.go`. The key invariant is: **a node must either bootstrap a new cluster or join an existing one, never both.** If a node has a persisted cluster ID, it joins; if not and no seed addresses are given, it bootstraps.

### What we build

```go
// internal/server/init.go

type ClusterID [16]byte  // UUID

type InitState struct {
    ClusterID ClusterID
    NodeID    NodeID
    Bootstrapped bool
}

// Bootstrap initializes a new single-node cluster.
// Assigns NodeID=1, generates ClusterID, writes initial state to engine.
func Bootstrap(engine storage.Engine, clock *hlc.Clock) (*InitState, error)

// Join contacts seed addresses to join an existing cluster.
// Gets assigned a new NodeID, receives cluster metadata via gossip.
func Join(ctx context.Context, rpcCtx *rpc.Context, seedAddrs []string) (*InitState, error)

// InitNode determines whether to bootstrap or join, then returns the init state.
// If the engine already has a persisted node ID, it's a restart (neither bootstrap nor join).
func InitNode(engine storage.Engine, clock *hlc.Clock, rpcCtx *rpc.Context,
    seedAddrs []string) (*InitState, error)
```

Node ID allocation for joining nodes:
```go
// NodeIDAllocator generates new NodeIDs.
// The next ID is stored as an inline MVCC value at a well-known key.
type NodeIDAllocator struct {
    engine storage.Engine
}

func (a *NodeIDAllocator) Allocate() (NodeID, error)
```

**Files**: `internal/server/init.go`, `internal/server/init_test.go`

**Verify**:
- Bootstrap: first node gets NodeID=1, ClusterID is non-zero, state persisted to engine
- Restart: node reads persisted state, gets same NodeID without re-bootstrapping
- Join: second node contacts first node, gets NodeID=2, receives cluster ID
- Three-node formation: bootstrap node 1, join node 2, join node 3 → all three know each other via gossip

---

## Step 8 — Clock Offset Tracking + Integration Tests + Blog

| | |
|---|---|
| **Builds on** | All above |
| **SCOPE.md** | M3.10, M3 verification checklist |

### Concept — Clock Offset Tracking

In a distributed system, no two clocks agree perfectly. CockroachDB needs to know *how much* clocks disagree because the uncertainty window (`maxOffset`) is critical for correctness — it determines when a read might encounter a "future" value that requires a restart.

During every heartbeat exchange, nodes include their current HLC timestamp. The receiver compares the sender's timestamp against its own clock, computing the **offset**. Over time, each node maintains a table of measured offsets to every peer.

If the measured offset exceeds `maxOffset`, something is wrong — the clocks are too far apart for the system's correctness guarantees. In production CockroachDB, the node self-terminates. In DucklingDB, we log a warning and track the offset for observability.

### What we build

```go
// Additions to internal/rpc/heartbeat.go

type RemoteClockMonitor struct {
    mu        sync.Mutex
    offsets   map[int32]RemoteOffset  // nodeID → measured offset
    maxOffset time.Duration
}

type RemoteOffset struct {
    Offset      time.Duration  // remote - local
    Uncertainty time.Duration  // measurement uncertainty
    MeasuredAt  time.Time
}

func NewRemoteClockMonitor(maxOffset time.Duration) *RemoteClockMonitor
func (m *RemoteClockMonitor) UpdateOffset(nodeID int32, offset RemoteOffset)
func (m *RemoteClockMonitor) GetOffset(nodeID int32) (RemoteOffset, bool)
func (m *RemoteClockMonitor) IsHealthy(nodeID int32) bool  // |offset| < maxOffset
```

### Integration Tests

Full-cluster integration tests proving M3 works end-to-end:

```go
// internal/server/integration_test.go

func TestThreeNodeCluster(t *testing.T)
// Bootstrap node 1, join nodes 2 and 3.
// Verify: all three discover each other via gossip within 5 seconds.

func TestBatchRequestAcrossNodes(t *testing.T)
// Put a key on node A via BatchRequest from node B.
// Get the key from node C → value matches.

func TestNodeLivenessDetection(t *testing.T)
// Start 3 nodes. Stop node 3.
// Verify: nodes 1 and 2 detect node 3 as dead within the liveness threshold.

func TestNodeRejoin(t *testing.T)
// Start 3 nodes. Stop node 3. Restart node 3.
// Verify: node 3 re-joins, gets current gossip state, epoch incremented.

func TestClockOffsetTracking(t *testing.T)
// Start 2 nodes with injected clock offset.
// Verify: each node measures the other's offset correctly.
```

### Engineering Blog

`docs/blog/23-networking-capstone.md` — tying together the M3 story:
- Why gossip instead of a central registry
- Protocol Buffers as the universal contract
- The heartbeat dual purpose (liveness + clock sync)
- How this sets up M4 (Raft messages travel over this same gRPC layer)
- Design choices & alternatives

**Files**: Update `internal/rpc/heartbeat.go`, `internal/server/integration_test.go`, `docs/blog/23-networking-capstone.md`

**Verify**:
- All integration tests pass
- Clock offset is correctly measured between two nodes with injected skew
- Offset exceeding maxOffset triggers a warning log
- `go test ./internal/rpc/... ./internal/gossip/... ./internal/server/... ./internal/kv/kvserver/...` — all pass

---

## Summary Table

| Step | Component | SCOPE IDs | Package |
|------|-----------|-----------|---------|
| 1 | Protobuf Definitions | M3.1, M3.4 | `internal/roachpb` |
| 2 | gRPC Server & Client | M3.2, M3.3 | `internal/rpc` |
| 3 | Node Identity & Server Skeleton | M3.5 | `internal/server` |
| 4 | KV Batch Service | M3.4 | `internal/kv/kvserver` |
| 5 | Gossip Protocol | M3.6, M3.7 | `internal/gossip` |
| 6 | Node Liveness | M3.8 | `internal/kv/kvserver/liveness` |
| 7 | Bootstrap & Join | M3.9 | `internal/server` |
| 8 | Clock Offset + Integration Tests + Blog | M3.10 | `internal/rpc`, `internal/server` |
