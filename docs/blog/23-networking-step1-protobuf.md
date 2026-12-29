# Building DucklingDB: Protobuf — The Universal Wire Contract

*Part 1 of the Networking & Cluster Discovery series (M3)*

---

## Where we are

M1 gave us a durable storage engine. M2 gave us ACID transactions. But everything so far lives inside a single process — call `MVCCPut`, get back an error, done.

The moment we want two DucklingDB nodes to talk, we need to answer a fundamental question: **what bytes go on the wire?**

This post covers how we define the shared vocabulary that every DucklingDB node speaks — Protocol Buffer message definitions for KV operations, node metadata, and transaction state.

---

## The problem: N packages, N² conversions

Imagine building the networking layer without a shared message package:

```
rpc/       defines its own Timestamp struct
gossip/    defines its own Timestamp struct
kvserver/  defines its own Timestamp struct
server/    defines its own Timestamp struct
```

Every boundary needs a conversion function. With 4 packages, that's up to 12 converters for a single type. Add `BatchRequest`, `NodeDescriptor`, `TxnMeta` and the combinatorial explosion becomes unmaintainable.

CockroachDB's solution: **one package (`roachpb`) defines every inter-node message**. Every other package imports it. In DucklingDB, this is `internal/proto/`.

---

## Why Protocol Buffers specifically?

We already use JSON serialization for MVCC metadata and transaction records (M1/M2). JSON works fine on a single node — it's human-readable and schema-tolerant. But for inter-node communication, three properties make protobuf the clear choice:

### 1. Compact binary encoding

A `BatchRequest` with 10 operations might be ~200 bytes in protobuf vs. ~2KB in JSON. Over a 1Gbps link, that's the difference between 625K batches/sec and 62K batches/sec. For an educational project the throughput doesn't matter, but understanding *why* production systems use binary encoding does.

### 2. Schema evolution via field numbering

Each proto field has a number (`int32 node_id = 1`). If we add `string region = 4` in v2, a v1 node simply ignores the unknown field. No deserialization errors, no version negotiation. This is how CockroachDB performs rolling upgrades — nodes running different versions can still communicate because proto is backward-compatible by design.

### 3. gRPC code generation

From a `.proto` service definition:

```proto
service Internal {
  rpc Batch(BatchRequest) returns (BatchResponse) {}
  rpc Heartbeat(PingRequest) returns (PingResponse) {}
}
```

`protoc` generates both the client stub and the server interface in Go. No hand-writing HTTP handlers, no manual serialization, no argument about REST vs. RPC. The proto file *is* the API contract.

---

## What we defined

Four proto files, each with a clear responsibility:

### `data.proto` — Primitive types

```proto
message Timestamp {
  int64 wall_time = 1;
  int32 logical = 2;
}
```

This mirrors our existing `hlc.Timestamp` exactly — same field names, same types. We provide `ToHLC()` / `FromHLC()` converters so the boundary is explicit: proto types on the wire, Go types inside the node.

`TxnMeta` carries enough transaction state for a remote node to participate in conflict resolution:

```proto
message TxnMeta {
  bytes id = 1;
  int32 status = 2;     // PENDING/COMMITTED/ABORTED
  int32 isolation = 3;  // SSI/SI
  Timestamp read_timestamp = 4;
  Timestamp write_timestamp = 5;
  Timestamp max_timestamp = 6;
  int32 priority = 7;
}
```

### `api.proto` — KV operations + batching

Individual requests (`GetRequest`, `PutRequest`, `DeleteRequest`, `ScanRequest`) are wrapped in a `RequestUnion` via proto's `oneof`:

```proto
message RequestUnion {
  oneof value {
    GetRequest get = 1;
    PutRequest put = 2;
    DeleteRequest delete = 3;
    ScanRequest scan = 4;
  }
}
```

The `oneof` ensures exactly one request type per slot — a type-safe tagged union. Then `BatchRequest` bundles multiple unions:

```proto
message BatchRequest {
  Header header = 1;              // timestamp + optional txn context
  repeated RequestUnion requests = 2;
}
```

This is the **BatchRequest pattern** from CockroachDB: instead of one RPC per KV operation, bundle them. A transaction that reads 5 keys and writes 3 sends one RPC with 8 requests, not eight RPCs.

### `metadata.proto` — Node and store descriptors

```proto
message NodeDescriptor {
  int32 node_id = 1;
  string address = 2;
  map<string, string> attrs = 3;
}
```

Gossiped to all nodes so every member knows how to reach every other member. The `attrs` map carries locality labels (`region`, `zone`) that the allocator uses in M4 for replica placement.

### `service.proto` — gRPC service definition

```proto
service Internal {
  rpc Batch(BatchRequest) returns (BatchResponse) {}
  rpc Heartbeat(PingRequest) returns (PingResponse) {}
}
```

Two methods. `Batch` handles all KV operations. `Heartbeat` handles liveness detection and clock offset measurement. Every other inter-node interaction in CockroachDB (Raft messages, range splits, lease transfers) gets its own RPC — we'll add those in M4.

---

## The conversion boundary

Proto types live on the wire. Go types (`hlc.Timestamp`, `mvcc.TxnID`) live inside the node. The boundary is explicit:

```go
func ToHLC(ts *Timestamp) hlc.Timestamp {
    if ts == nil {
        return hlc.Timestamp{}
    }
    return hlc.Timestamp{WallTime: ts.WallTime, Logical: ts.Logical}
}

func FromHLC(ts hlc.Timestamp) *Timestamp {
    return &Timestamp{WallTime: ts.WallTime, Logical: ts.Logical}
}
```

Why not use proto types everywhere? Two reasons:

1. **Generated code is verbose** — proto's `GetWallTime()` accessor with nil checks is clunkier than `ts.WallTime` for internal logic.
2. **Decoupling** — if we ever changed the wire format (unlikely but possible), internal code wouldn't need to change.

CockroachDB actually *does* use proto types internally (`roachpb.Timestamp` is a proto). That's pragmatic for a production system. For DucklingDB, the explicit boundary is more educational — you can see exactly where the "network world" ends and the "engine world" begins.

---

## Design choices & alternatives

### Why not just use JSON everywhere?

We already use JSON for MVCC metadata and transaction records. Three reasons to switch for the wire:

| Concern | JSON | Protobuf |
|---------|------|----------|
| Size | ~10x larger | Compact varint encoding |
| Schema evolution | No guarantees | Field numbers + unknown field preservation |
| Code generation | Manual | `protoc` generates client/server stubs |

For on-disk formats (MVCC metadata), JSON remains fine — human-readable debugging outweighs the size overhead on a learning project. For the wire, proto is the right tool.

### Why not FlatBuffers or Cap'n Proto?

Both avoid the marshal/unmarshal step entirely (zero-copy reads). But they add complexity (buffer builders, offset management) and CockroachDB uses standard protobuf. Since we're mirroring CRDB's architecture, proto is the natural choice.

### Why `oneof` for RequestUnion instead of `Any`?

Proto's `Any` type can hold any message (like Go's `interface{}`), but it requires a type URL registry and runtime type resolution. `oneof` is statically typed — the compiler knows exactly which message types are valid, and the generated code has type-safe accessor methods (`GetGet()`, `GetPut()`). Matches CockroachDB's approach.

### Why separate `Header` from individual requests?

The `Header` carries the batch-level timestamp and transaction context. All requests in a batch share the same header. This avoids repeating the same 50+ bytes of `TxnMeta` in every request. CockroachDB does exactly this — `BatchRequest.Header` contains the `Txn` field, individual requests carry only their key/value.

---

## Takeaways

1. **Proto as contract** — the `.proto` files are the authoritative definition of what nodes say to each other. Everything else (Go code, tests, docs) derives from them.

2. **BatchRequest is the primary RPC** — no individual Get/Put RPCs. Every operation goes through a batch, even if it's a batch of one. This reduces round trips and simplifies the server (one handler, not four).

3. **Conversion boundary** — proto types on the wire, native Go types inside. The boundary is explicit and testable.

4. **Nine tests, all passing** — round-trip marshal/unmarshal for every message type proves the generated code works and our converters are correct.

Next up: **Step 2 — gRPC Server & Client**, where these proto definitions come to life as actual network services.
