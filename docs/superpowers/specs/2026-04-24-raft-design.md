# Raft Consensus Layer Design — DucklingDB M4

**Date:** 2026-04-24
**Scope:** From-scratch Raft implementation with fixed membership and single range. No snapshots, no range splits, no dynamic membership changes.

---

## Goal

Replicate every write across all nodes using a from-scratch Raft implementation modeled after the etcd/raft Ready loop pattern. After M4, a write committed on the leader is durably replicated to a quorum before the client receives a response. Reads are served by the leader (leader = leaseholder, no separate lease mechanism). New nodes must join before any writes occur (no snapshot-based catch-up).

---

## Scope

**In scope:**
- Leader election (randomized timeouts, RequestVote RPCs)
- Log replication (AppendEntries RPCs, commit on quorum ack)
- Heartbeat (leader sends periodic empty AppendEntries to maintain authority)
- Raft state persistence (HardState + log entries stored in LSM)
- Ready loop (decouple state machine from I/O)
- Apply layer (committed entries → MVCC writes)
- gRPC transport for Raft messages
- Single range covering the entire keyspace
- Fixed membership (peers defined at node startup, no ConfChange)

**Out of scope:**
- Log snapshots (new nodes must join with empty engine)
- Dynamic membership changes
- Range splits / multiple ranges
- Separate lease mechanism (leader = leaseholder)
- Pre-vote, leadership transfer

---

## Architecture

```
internal/raft/
  ├── raft.go      — RawNode: pure state machine (Follower/Candidate/Leader)
  ├── log.go       — RaftLog: in-memory log + LogStorage interface
  ├── message.go   — Message types, Entry, HardState, SoftState, Ready
  └── storage.go   — LogStorage: persist log entries + HardState to LSM

internal/kv/kvserver/
  └── replica.go   — Replica: owns RawNode, runs Ready loop, applies to MVCC

internal/proto/raft.proto    — RaftMessage, RaftEntry protobuf definitions
internal/proto/service.proto — add RaftService { Step(RaftMessage) }
internal/server/node.go      — start Replica for range 1 on boot
```

---

## Raft State Machine (`internal/raft/raft.go`)

The Raft core is **pure** — no goroutines, no I/O, no timers. The caller drives it via `Tick()` (called every 10ms) and `Step(msg Message)` (on incoming network message). After each call, the caller drains `Ready()` to collect pending work.

### RawNode

```go
type RawNode struct {
    id       uint64
    state    StateType   // Follower | Candidate | Leader
    term     uint64
    votedFor uint64
    log      *RaftLog
    peers    []uint64    // fixed at construction
    votes    map[uint64]bool

    leadID   uint64
    electionElapsed  int
    heartbeatElapsed int
    electionTimeout  int  // randomized 10–20 ticks
    heartbeatTimeout int  // fixed 3 ticks

    msgs []Message   // outbound messages, drained by Ready()
}

func NewRawNode(id uint64, peers []uint64, storage LogStorage) *RawNode
func (rn *RawNode) Tick()
func (rn *RawNode) Step(m Message) error
func (rn *RawNode) Propose(data []byte) error
func (rn *RawNode) Ready() Ready
func (rn *RawNode) Advance(rd Ready)
func (rn *RawNode) HasReady() bool
func (rn *RawNode) Lead() uint64
```

### State transitions

```
Follower
  → Candidate  when electionElapsed >= electionTimeout (no heartbeat received)
  → Follower   when message with higher term arrives

Candidate
  → Leader     when votes received from quorum (len(peers)/2 + 1)
  → Follower   when message with higher term arrives, or AppendEntries from valid leader

Leader
  → Follower   when message with higher term arrives
```

On becoming **Candidate**: increment term, vote for self, send RequestVote to all peers, reset election timer.

On becoming **Leader**: send empty AppendEntries (heartbeat) to all peers immediately, initialize `nextIndex[peer] = lastLogIndex+1` and `matchIndex[peer] = 0`.

### Ready struct

```go
type Ready struct {
    SoftState  *SoftState  // non-nil when lead or state changes
    HardState  HardState   // persist if != prev HardState (term, votedFor, commit)
    Entries    []Entry     // persist to log before sending Messages
    Messages   []Message   // send after persisting Entries
    CommittedEntries []Entry // apply to state machine
}

type HardState struct {
    Term     uint64
    VotedFor uint64
    Commit   uint64
}

type SoftState struct {
    Lead      uint64
    RaftState StateType
}
```

The caller must:
1. Persist `HardState` if changed
2. Persist `Entries` to log storage
3. Send `Messages` to peers
4. Apply `CommittedEntries` to MVCC
5. Call `Advance(rd)` to signal completion

---

## Message Types (`internal/raft/message.go`)

```go
type MessageType uint8

const (
    MsgHup            MessageType = iota // internal: trigger election
    MsgBeat                              // internal: trigger heartbeat
    MsgVote                              // RequestVote
    MsgVoteResp                          // RequestVote response
    MsgApp                               // AppendEntries
    MsgAppResp                           // AppendEntries response
    MsgHeartbeat                         // leader heartbeat (empty AppendEntries)
    MsgHeartbeatResp                     // heartbeat response
    MsgProp                              // internal: client proposal
)

type Message struct {
    Type       MessageType
    To         uint64
    From       uint64
    Term       uint64
    LogTerm    uint64   // term of prevLogIndex entry (AppendEntries)
    Index      uint64   // prevLogIndex (AppendEntries) or matchIndex (AppendEntriesResp)
    Entries    []Entry
    Commit     uint64   // leaderCommit
    Reject     bool     // vote denied or AppendEntries failed
    RejectHint uint64   // follower's last log index (for nextIndex backtrack)
}

type Entry struct {
    Term  uint64
    Index uint64
    Data  []byte  // serialized BatchRequest, nil for no-op
}
```

---

## Log (`internal/raft/log.go`)

```go
type RaftLog struct {
    storage  LogStorage
    entries  []Entry   // in-memory cache of unstable entries
    committed uint64
    applied   uint64
    offset    uint64   // entries[0].Index = offset+1
}

func newRaftLog(storage LogStorage) *RaftLog
func (l *RaftLog) append(entries ...Entry) uint64
func (l *RaftLog) entries(lo, hi uint64) []Entry
func (l *RaftLog) term(index uint64) (uint64, error)
func (l *RaftLog) lastIndex() uint64
func (l *RaftLog) lastTerm() uint64
func (l *RaftLog) commitTo(index uint64)
func (l *RaftLog) appliedTo(index uint64)
func (l *RaftLog) nextEntries() []Entry    // committed but not yet applied
func (l *RaftLog) unstableEntries() []Entry  // not yet persisted
func (l *RaftLog) stableTo(index, term uint64)
func (l *RaftLog) isUpToDate(index, term uint64) bool
func (l *RaftLog) maybeCommit(maxIndex, term uint64) bool
```

---

## Log Storage (`internal/raft/storage.go`)

Raft log entries and HardState are stored in the LSM under reserved keys:

```
\x00raft/log/<8-byte-big-endian-index>   →  serialized Entry (term + data)
\x00raft/hardstate                        →  serialized HardState
```

```go
type LogStorage interface {
    InitialState() (HardState, error)
    Entries(lo, hi uint64) ([]Entry, error)
    Term(index uint64) (uint64, error)
    LastIndex() (uint64, error)
    FirstIndex() (uint64, error)
    AppendEntries(entries []Entry) error
    SaveHardState(hs HardState) error
}
```

On restart, `RawNode` loads `InitialState()` from `LogStorage` to restore `term`, `votedFor`, and `commitIndex`. Entries not yet applied are re-applied to MVCC.

---

## Transport (`internal/proto/raft.proto` + `service.proto`)

New protobuf message:

```protobuf
message RaftMessage {
    uint64 range_id  = 1;
    uint64 from      = 2;
    uint64 to        = 3;
    uint64 term      = 4;
    uint64 log_term  = 5;
    uint64 index     = 6;
    uint64 commit    = 7;
    MessageType type = 8;
    bool   reject    = 9;
    uint64 reject_hint = 10;
    repeated RaftEntry entries = 11;
}

message RaftEntry {
    uint64 term  = 1;
    uint64 index = 2;
    bytes  data  = 3;
}

enum MessageType {
    MSG_VOTE           = 0;
    MSG_VOTE_RESP      = 1;
    MSG_APP            = 2;
    MSG_APP_RESP       = 3;
    MSG_HEARTBEAT      = 4;
    MSG_HEARTBEAT_RESP = 5;
}

message RaftMessageResponse {}
```

New gRPC service added to `service.proto`:

```protobuf
service RaftService {
    rpc Step(RaftMessage) returns (RaftMessageResponse);
}
```

The Replica sends messages by looking up the target node's address via gossip (already available on `Node`) and calling `Step` via the existing `rpc.Context` connection pool. Messages are sent asynchronously (fire-and-forget per message — Raft handles retries via heartbeat).

---

## Replica / Ready Loop (`internal/kv/kvserver/replica.go`)

`Replica` owns a `RawNode`, a `LogStorage`, and a reference to `node.engine`. It runs the Ready loop in a dedicated goroutine.

```go
type Replica struct {
    rangeID uint64
    node    *server.Node   // for engine, clock, rpc
    rn      *raft.RawNode
    storage *raft.LSMLogStorage
    ticker  *time.Ticker   // 10ms
    stopc   chan struct{}
    propc   chan []byte     // proposals from clients
    stepc   chan raft.Message // inbound messages from peers
}

func NewReplica(rangeID uint64, node *server.Node, peers []uint64) (*Replica, error)
func (r *Replica) Start()
func (r *Replica) Stop()
func (r *Replica) Propose(data []byte) error
func (r *Replica) Step(msg raft.Message)
```

### Ready loop

```
for {
    select {
    case <-r.ticker.C:
        r.rn.Tick()
    case data := <-r.propc:
        r.rn.Propose(data)
    case msg := <-r.stepc:
        r.rn.Step(msg)
    }

    if !r.rn.HasReady() {
        continue
    }

    rd := r.rn.Ready()

    // 1. Persist HardState if changed
    if !raft.IsEmptyHardState(rd.HardState) {
        r.storage.SaveHardState(rd.HardState)
    }

    // 2. Persist new log entries
    if len(rd.Entries) > 0 {
        r.storage.AppendEntries(rd.Entries)
    }

    // 3. Send messages to peers (async)
    for _, msg := range rd.Messages {
        go r.sendMessage(msg)
    }

    // 4. Apply committed entries to MVCC
    for _, entry := range rd.CommittedEntries {
        r.applyEntry(entry)
    }

    // 5. Advance
    r.rn.Advance(rd)
}
```

### Apply

Each committed entry's `Data` field is a serialized `BatchRequest`. `applyEntry` deserializes it and calls the existing `BatchHandler.Execute` on the local engine with a fixed timestamp from `node.clock.Now()`.

No-op entries (empty `Data`, produced on leader election) are skipped.

---

## Write Path (new)

```
Client SQL write
  → Executor.Execute(sql) → BatchRequest
  → Replica.Propose(encodedBatchRequest)
  → RawNode.Propose → appended to Raft log
  → replicated to quorum via AppendEntries
  → committed → applied on all replicas via applyEntry
  → response returned to client
```

The executor calls `replica.Propose` instead of writing to MVCC directly. The Replica blocks until the entry is applied (via a `doneCh` keyed by log index).

---

## Read Path

Only the leader handles reads. Non-leaders return an error with the leader's node ID. The caller (REPL / future routing layer) retries against the leader's address (learned via gossip).

This is a simplification — linearizable reads in production require either going through Raft or using lease-based read timestamps. For M4 this is acceptable.

---

## Node startup

`NodeConfig` gains a `Peers []string` field — addresses of all cluster members including self. On boot:

1. `Node` starts gossip as before
2. Waits for all peers to appear in gossip (timeout: 10s)
3. Maps each peer address → `NodeID` via gossip
4. Constructs `Replica` with `peers = []uint64{nodeID1, nodeID2, nodeID3}`
5. Starts the Replica's Ready loop

The first node to start with the lowest NodeID becomes the initial Raft leader via election.

---

## Timers

| Timer | Value | Purpose |
|-------|-------|---------|
| Tick interval | 10ms | Clock for Raft timeouts |
| Election timeout | 10–20 ticks (100–200ms) | Randomized per-node |
| Heartbeat timeout | 3 ticks (30ms) | Leader sends heartbeat |

---

## Key invariants

1. `Entries` in Ready are persisted **before** `Messages` are sent — a follower never receives entries that the leader hasn't persisted.
2. `HardState` (term, votedFor, commit) is persisted atomically per Ready round.
3. `Advance` is called only after all steps above complete — no concurrent Ready rounds.
4. A leader applies no-op entry on election (forces commit of prior term's entries).

---

## New files summary

```
internal/raft/raft.go          — RawNode state machine
internal/raft/log.go           — RaftLog
internal/raft/message.go       — Message, Entry, HardState, SoftState, Ready types
internal/raft/storage.go       — LogStorage interface + LSMLogStorage implementation
internal/kv/kvserver/replica.go — Replica, Ready loop, apply
internal/proto/raft.proto      — RaftMessage, RaftEntry, RaftService
```

## Modified files

```
internal/proto/service.proto   — add RaftService
internal/server/node.go        — start Replica on boot, add Peers to NodeConfig
cmd/ducklingdb/main.go         — pass --peers flag to NodeConfig
```

---

## Out of scope for M4

- Snapshots — new nodes must start with an empty engine before any writes
- Dynamic membership changes (ConfChange)
- Range splits, multiple ranges
- Separate lease mechanism (leader = leaseholder)
- Pre-vote, leadership transfer
- Coalesced heartbeats
