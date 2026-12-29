# Building DucklingDB: gRPC Server & Client — Nodes That Can Talk

*Part 2 of the Networking & Cluster Discovery series (M3)*

---

## Where we are

Step 1 defined the proto messages — the vocabulary. But a vocabulary without speakers is just a dictionary on a shelf. In this step we build the speakers: a gRPC server that listens for incoming RPCs, a client connection pool that dials peers, and a heartbeat service that proves the whole pipeline works end-to-end.

After this step, two DucklingDB processes can send each other heartbeats over the network, including HLC timestamps that propagate causality between nodes.

---

## The three components

### 1. Server — listen and serve

```go
type Server struct {
    grpcServer *grpc.Server
    listener   net.Listener
}
```

The server does two things: bind a TCP port (`net.Listen`) and serve gRPC requests (`grpcServer.Serve`). The key design decision: **`NewServer` binds the port immediately, `Start` launches serving in a goroutine.**

Why split them? Because services must be registered *between* `NewServer` and `Start`. gRPC panics if you register a service after serving has begun. The two-phase setup makes this impossible to get wrong:

```go
srv, _ := NewServer(":0")                              // port bound
proto.RegisterInternalServer(srv.GRPCServer(), impl)    // register services
srv.Start()                                             // start serving
```

Using `":0"` tells the OS to pick a random free port — essential for tests that run in parallel. `srv.Addr()` returns the actual resolved address.

### 2. Context — connection pool

```go
type Context struct {
    mu    sync.Mutex
    conns map[string]*grpc.ClientConn
    opts  []grpc.DialOption
}
```

When node A needs to talk to node B, it calls `GRPCDialNode(addr)`. The first call dials a new connection; subsequent calls return the cached one. This is the same pattern as CockroachDB's `nodedialer.Dialer`.

`grpc.NewClient` creates the connection lazily — it doesn't actually open a TCP socket until the first RPC. This means `GRPCDialNode` is cheap and never blocks on network I/O.

The dial options are shared across all connections. Right now the only option is `insecure.NewCredentials()` (plaintext, no TLS). If we added TLS later, we'd change it in one place.

### 3. HeartbeatService — the first real RPC

```go
func (h *HeartbeatService) Heartbeat(_ context.Context, req *PingRequest) (*PingResponse, error) {
    if req.ServerTime != nil {
        h.clock.Update(proto.ToHLC(req.ServerTime))  // HLC causality propagation
    }
    now := h.clock.Now()
    return &PingResponse{NodeId: h.nodeID, ServerTime: proto.FromHLC(now)}, nil
}
```

The heartbeat does three things in three lines:

1. **Receive the sender's HLC timestamp** and feed it to `clock.Update()` — this is how HLC causality crosses the network boundary. If the sender's clock is ahead, our clock jumps forward.
2. **Read our own clock** after the update — this timestamp is guaranteed to be greater than the sender's.
3. **Return our identity and timestamp** — the sender can now update *its* clock, closing the causality loop.

The service embeds `UnimplementedInternalServer`. This is a gRPC pattern: the generated interface has methods for *all* RPCs (`Batch` + `Heartbeat`), but we only implement `Heartbeat` now. The embedded type provides default "unimplemented" responses for `Batch` until Step 4.

---

## Trace: a heartbeat across two nodes

```
Node 2 (client)                         Node 1 (server)
──────────────                          ──────────────
clock = {wall: 500, logical: 0}         clock = {wall: 1000, logical: 0}

PingRequest{
  node_id: 2,
  server_time: {500, 0}
}  ──────────────────────────────────▸

                                        clock.Update({500, 0})
                                          → wall(1000) > remote(500)
                                          → clock stays at {1000, 1}
                                        clock.Now() → {1000, 2}

                  ◂──────────────────── PingResponse{
                                          node_id: 1,
                                          server_time: {1000, 2}
                                        }

clock.Update({1000, 2})
  → remote(1000) > local(500)
  → clock jumps to {1000, 3}
```

After one heartbeat exchange, both nodes' clocks are synchronized past `{1000, 2}`. This is HLC doing its job — causality propagated over the network without any clock synchronization protocol.

---

## Design choices & alternatives

### Why `net.Listen` in the constructor, not in `Start`?

If port binding fails (port already in use), you want to know immediately — not after registering services and building up state. Fail-fast at construction time.

### Why `grpc.NewClient` instead of `grpc.Dial`?

`grpc.Dial` is deprecated in newer gRPC-Go versions. `NewClient` has the same functionality but doesn't attempt to connect immediately — the connection is established lazily on the first RPC. This is better for startup: you can create connections to all peers without blocking on network handshakes.

### Why embed `UnimplementedInternalServer`?

The alternative is implementing every method in the `InternalServer` interface right now, returning "not implemented" errors manually. The embedded type does this automatically and is forward-compatible — if we add new RPCs to the proto, the embedded type provides defaults for them too.

### Why not a bidirectional streaming heartbeat?

CockroachDB uses both unary heartbeats and streaming RPCs. Streaming would let us send continuous heartbeats on a single connection with less overhead. But unary is simpler, debuggable (each heartbeat is an independent request/response), and sufficient for DucklingDB's scale. We can always add streaming later if needed.

---

## Takeaways

1. **Two-phase server setup** — bind port in constructor, register services, then start. Prevents the "registered after serving" panic.

2. **Connection pool is lazy** — `grpc.NewClient` doesn't connect until the first RPC. Cheap to create, no startup blocking.

3. **Heartbeat = liveness + causality** — one RPC serves two purposes. The HLC update inside the heartbeat handler is the mechanism by which distributed clocks stay synchronized in CockroachDB.

4. **Four tests, all passing** — server lifecycle, heartbeat round-trip, connection caching, and HLC propagation across the network.

Next up: **Step 3 — Node Identity & Server Skeleton**, where we build the `Node` struct that owns the engine, clock, and RPC layer.
