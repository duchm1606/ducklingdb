# M3 Capstone: Building a Distributed Node Layer for DucklingDB

With M3 complete, DucklingDB can now run as a real multi-node cluster. This post ties together every piece built in the networking milestone — from the raw gRPC wire to the liveness heartbeat — and explains how they compose into a working distributed system.

---

## What we built

Six weeks ago the codebase had a fast single-node MVCC engine. Today it has:

| Step | Component | What it does |
|------|-----------|--------------|
| 1 | Protobuf definitions | Shared wire format for all inter-node RPCs |
| 2 | gRPC server / client pool | Efficient multiplexed connections with HLC propagation |
| 3 | Node skeleton | Lifecycle object tying all subsystems together |
| 4 | KV Batch handler | Exposes MVCC engine over the network |
| 5 | Gossip protocol | Epidemic cluster-state dissemination |
| 6 | Node liveness | Epoch-based dead-node detection |
| 7 | Bootstrap & Join | One-time cluster formation and node enrollment |
| 8 | Clock offset monitor | NTP-style skew measurement across peers |

---

## The startup sequence

When `Node.Start()` is called, subsystems fire in a specific order:

```
rpcServer.Start()      ← accept connections
gossip.Start()         ← begin epidemic rounds
liveness.Start()       ← write first heartbeat immediately
startHeartbeatWorker() ← measure peer clock offsets on a ticker
```

Order matters. The RPC server must be listening before gossip can dial peers, and gossip must be running before liveness gossips its first record.

---

## How cluster formation works

`InitNode` detects three scenarios by looking at the engine's persisted state:

```
engine has \x00node-id key?
  yes → Restart: load stored ClusterID + NodeID
  no, no JoinAddrs → Bootstrap: generate UUID, self = NodeID 1
  no, JoinAddrs given → Join: dial seed, call AllocateNodeID RPC
```

The `AllocateNodeID` RPC is the simplest distributed critical section in the codebase: a monotonic counter in the engine. It is safe because joining is serialized through a single seed node at formation time.

---

## Gossip: epidemic with high-water marks

The gossip protocol is a bidirectional streaming RPC where two nodes exchange deltas — only the entries the peer hasn't seen yet.

**The key invariant** that makes this efficient is the per-origin sequence number stamped into every `Info` when it is created:

```
OrigStamp: seqGen.Add(1)   // monotonically increasing per node
```

The `HighWater` map tracks the highest `OrigStamp` seen from each origin. A `Delta(peerHighWater)` query returns only items whose `OrigStamp > peerHighWater[originNodeID]`. Once two nodes are fully synced, every subsequent gossip round sends zero bytes of payload — only the high-water maps travel across the wire.

This is functionally identical to CockroachDB's gossip convergence mechanism, scaled down to fit in a single file.

---

## Liveness: epochs prevent zombie writes

Each node periodically writes a `Liveness` record:

```go
type Liveness struct {
    NodeID     int32
    Epoch      int64         // incremented on every restart
    Expiration hlc.Timestamp // now + livenessThreshold
}
```

The epoch is the critical safety mechanism. When a node crashes and restarts, it reads the old epoch from the engine and writes `epoch + 1`. Any concurrent operation still authorized under the old epoch is now stale and must be rejected. This is the distributed analogue of a lease renewal — without it, a partitioned node could hold a "lease" indefinitely.

Liveness records are gossiped so every node can answer `IsLive(nodeID)` locally without an RPC.

---

## Heartbeat does two jobs

The `Heartbeat` RPC is used for two distinct purposes that are easy to conflate:

**1. HLC propagation (causality)** — When the server receives a `PingRequest`, it calls `clock.Update(req.ServerTime)` before reading its own time:

```go
func (h *HeartbeatService) Heartbeat(_ context.Context, req *pb.PingRequest) (*pb.PingResponse, error) {
    if req.ServerTime != nil {
        h.clock.Update(pb.ToHLC(req.ServerTime))  // advance HLC if sender is ahead
    }
    now := h.clock.Now()
    return &pb.PingResponse{NodeId: h.nodeID, ServerTime: pb.FromHLC(now)}, nil
}
```

This is the HLC guarantee: the server's clock cannot go backward relative to any timestamp it has ever seen. If the caller's HLC is ahead of the server's wall clock, the server's logical component ratchets forward so that any future operation on the server is causally after the caller's operation.

**2. Clock offset measurement (observability)** — The caller then uses the response to compute the skew between its clock and the server's clock (covered below). This is a monitoring concern, not a correctness concern.

These two jobs live in the same RPC because they share the same round trip. Separating them would double the network overhead for no benefit.

---

## Clock offsets: NTP in 30 lines

The `RemoteClockMonitor` implements NTP-style clock offset measurement in `MeasureOffsetFromClient`:

```
tBefore = now()
send Heartbeat RPC (carries our HLC timestamp)
tAfter = now()

rtt = tAfter - tBefore
offset = serverWallTime - (tBefore + rtt/2)
```

The intuition: `tBefore + rtt/2` is our best estimate of "what time was it on this machine when the server processed our request." The difference is the clock skew.

This feeds `RemoteClockMonitor.IsHealthy(nodeID)`, which checks `|offset| <= maxOffset`. In CockroachDB this guard is used to reject reads if a clock is too far out of sync — clock skew beyond `maxOffset` can cause reads to miss causally later writes.

---

## Integration test walkthrough

`TestClockOffsetTracking` illustrates the full pipeline in miniature:

1. Boot two nodes with `HeartbeatInterval: 50ms`
2. Manually add n1 as a gossip peer of n2 (so `measurePeerOffsets` dials n1)
3. Sleep 200ms — two heartbeat ticks
4. Assert `n2.ClockMonitor().GetOffset(n1.NodeID())` returns a measurement

No mocking, no stubs: two real gRPC servers, a real MVCC engine, real HLC clocks.

`TestNodeLivenessDetection` is more surgical — it stops the stopper directly (halting heartbeats) without closing the engine, then asserts that `IsLive` returns false once `livenessThreshold` elapses.

---

## Design choices & alternatives

### Why bidirectional streaming for gossip instead of unary RPCs?

A unary "push" or "pull" would require two RPCs per round (send my state, receive yours). Bidirectional streaming collapses this into one RPC: the client sends its state and reads the response on the same stream. The overhead difference is small at low node counts, but at 100+ nodes with 1-second rounds the saved handshakes add up. More importantly, the stream stays open, so future extensions (continuous push on state change) require no protocol change.

Alternatives considered:
- **Unary push + pull**: simpler to reason about, but doubles round-trip count
- **Fan-out broadcast**: every node sends to every other node — O(N²) messages, fine at 3 nodes, unusable at 300
- **Pub/sub middleware (NATS, Redis)**: removes the custom gossip entirely, but adds an external dependency and a single-point-of-failure for cluster state

### Why epoch-based liveness instead of a lease mechanism?

Leases require the lessor to track lease holders and revoke them on crash. With epochs, the crashed node self-invalidates on restart: it bumps its own epoch, and any code that cached the old epoch rejects it automatically. There is no centralized lease manager and no revocation message — the clock does the work.

Alternative: **Raft-based distributed lock** (like etcd's `/leader` key). Strictly more correct, but requires Raft to be running, which M3 does not include yet. Epochs are sufficient for the current single-leader-per-range model we are heading toward.

### Why store liveness in the engine instead of memory only?

If liveness were only in memory, a restarted node would begin at epoch 1 every time. Any node that cached `epoch=5` would see the new epoch as a regression and refuse operations. By persisting the epoch, a restarted node always starts at `storedEpoch + 1`, which is strictly greater than any cached value — even across crash-recovery cycles.

### Why is `Stopper` in `internal/util/stop` and not in `server`?

Import cycles. `gossip` needed to accept a `Stopper` from the `server` package, but `server` imports `gossip` to construct a `Gossip` instance. If `Stopper` lived in `server`, the dependency graph would be:

```
server → gossip → server   ← cycle, Go refuses to compile
```

The fix: move the actual implementation to a neutral package (`internal/util/stop`) that neither `server` nor `gossip` depends on. `server` then re-exports it as a type alias so callers inside the package see `server.Stopper` unchanged:

```go
// server/stopper.go
type Stopper = stop.Stopper   // type alias, not a new type
```

A type alias means `*server.Stopper` and `*stop.Stopper` are the same type at compile time — no wrapping, no conversion. Callers in `gossip` import `util/stop`; callers in `server` use the alias. The cycle is broken without duplicating any code.

### Why is `NodeIDAllocator` not safe for concurrent use?

Because node joins during cluster formation are serialized by design: a joining node calls one seed, which holds the allocator. In the current implementation, races cannot occur unless two nodes simultaneously call `AllocateNodeID` on the same seed — which would require two TCP connections in flight at the same moment. For the educational scope of DucklingDB this is acceptable. A production system would wrap the allocator in a mutex or use an atomic compare-and-swap against the engine.

---

## Takeaways

- **Gossip with high-water marks** gives you O(log N) convergence and zero-cost idle rounds. The key primitive is stamping each item with a monotonic sequence number at creation.
- **Epoch-based liveness** is a self-invalidating lease: the crashed node does the cleanup work on restart, removing any need for a revocation protocol.
- **NTP-style clock offset measurement** can be implemented in 30 lines of code once you have a Heartbeat RPC. The `rtt/2` term is the key insight.
- **Two-phase gRPC setup** (bind port → register services → Start) lets you know the listening address before you call `Start()`, which is essential for tests using `:0`.
- Real integration tests that boot actual goroutines, actual gRPC servers, and an actual on-disk engine catch an entire class of bugs that unit tests with mocks cannot — particularly around lifecycle ordering and concurrent startup.

With M3 complete, the foundation for Raft-based consensus (M4) is in place: every node has an identity, a mechanism for detecting failures, and a gossip channel for propagating cluster state changes.
