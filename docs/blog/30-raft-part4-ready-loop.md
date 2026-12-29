# Raft, Part 4 — The Ready Loop: Separating the State Machine From I/O

The most important architectural decision in DucklingDB's Raft implementation is also the least visible one: `RawNode` does not touch the disk, the network, or any goroutine. It is a pure state machine. This post explains why that matters, what the `Ready` struct carries, the strict ordering constraints in `handleReady`, and how the `Replica` bridges the gap between the pure state machine and real I/O.

---

## Why `RawNode` has no I/O

A state machine that performs I/O directly is hard to test. You cannot drive it deterministically — you have to wait for disk flushes, network round trips, and timer fires. You cannot inject failures at specific points without mocking large subsystems. You cannot run a hundred logical steps in a unit test without booting a real gRPC server.

`RawNode` solves this by owning nothing but state. Feed it messages and ticks, read its output from `Ready()`:

```go
type RawNode struct {
    id    uint64
    state StateType
    term  uint64
    votedFor uint64
    votes map[uint64]bool
    leadID uint64
    peers  []uint64
    nextIndex  map[uint64]uint64
    matchIndex map[uint64]uint64
    log *RaftLog
    electionElapsed  int
    heartbeatElapsed int
    electionTimeout  int
    msgs     []Message
    prevSoft *SoftState
    prevHard HardState
}
```

No `net.Conn`. No `*os.File`. No `sync.Mutex` protecting concurrent access from multiple goroutines. The run loop in `Replica` is the only goroutine that ever touches `RawNode`, so no locks are needed.

The practical result: the Raft tests in `raft_test.go` drive full election and replication scenarios by calling `rn.Tick()` and `rn.Step(msg)` in sequence, asserting on `rn.Ready()` output, with no goroutines started. The test runs in microseconds.

---

## The `Ready` struct

```go
type Ready struct {
    SoftState        *SoftState // non-nil only on state/lead change
    HardState        HardState
    Entries          []Entry    // unstable entries to persist
    Messages         []Message
    CommittedEntries []Entry    // entries to apply to the state machine
}
```

Each field represents a category of work the caller must handle:

**`SoftState`**: volatile state — current leader ID and this node's role (follower, candidate, leader). Non-nil only when something changed. The `Replica` uses this to update `leadID` atomically, so `Propose()` calls from other goroutines can check whether they're talking to the leader.

**`HardState`**: durable Raft state — `Term`, `VotedFor`, `Commit`. This must be persisted to disk before the node responds to any RPC. If this is lost across a crash, the node might vote twice in the same term, breaking election safety.

**`Entries`**: unstable log entries that haven't been persisted yet. These must reach stable storage before the corresponding messages are sent, so that if the sender crashes immediately after sending, the entries can be recovered on restart.

**`Messages`**: outbound messages to deliver to peers. These go out over gRPC in the production code.

**`CommittedEntries`**: entries that have been committed (replicated to a quorum) and are ready to be applied to the state machine — in DucklingDB's case, to the MVCC engine via the `BatchHandler`.

---

## The mandatory ordering in `handleReady`

The order of operations inside `handleReady` is not arbitrary. Each step has a "why this must come before that" reason:

```go
func (r *Replica) handleReady() {
    if !r.rn.HasReady() {
        return
    }
    rd := r.rn.Ready()

    // 0. Update leadID atomically
    if rd.SoftState != nil {
        r.leadID.Store(rd.SoftState.Lead)
    }

    // 1. Persist HardState
    if !raft.IsEmptyHardState(rd.HardState) {
        if err := r.storage.SaveHardState(rd.HardState); err != nil { ... }
    }

    // 2. Persist Entries and assign pending proposal done channels
    if len(rd.Entries) > 0 {
        if err := r.storage.AppendEntries(rd.Entries); err != nil { ... }
        for _, e := range rd.Entries {
            if len(r.pendingProps) > 0 && e.Data != nil {
                prop := r.pendingProps[0]
                r.pendingProps = r.pendingProps[1:]
                r.mu.Lock()
                r.pending[e.Index] = prop.doneCh
                r.mu.Unlock()
            }
        }
    }

    // 3. Send messages
    if len(rd.Messages) > 0 {
        r.sendFn(rd.Messages)
    }

    // 4. Apply committed entries
    for _, entry := range rd.CommittedEntries {
        r.applyEntry(entry)
    }

    // 4b. Persist applied index
    if len(rd.CommittedEntries) > 0 {
        last := rd.CommittedEntries[len(rd.CommittedEntries)-1]
        if err := r.storage.SaveApplied(last.Index); err != nil { ... }
    }

    // 5. Advance
    r.rn.Advance(rd)
}
```

**HardState before Entries**: `HardState.VotedFor` must be written before any `MsgVoteResp` is sent. If we persisted entries first, sent a vote response, then crashed before persisting the vote, the node would restart without knowing it already voted — and could vote again in the same term for a different candidate.

**Entries before Messages**: `rd.Entries` are log entries this node just accepted. `rd.Messages` include `MsgAppResp` messages that tell the leader these entries were received. If we sent the responses first and then crashed before persisting the entries, the leader would advance its commit index based on entries that no longer exist on this follower after the crash. The invariant "a node only confirms what it has durably stored" must hold.

**Messages before Apply**: committed entries are safe to apply in any order relative to sending messages, but applying before sending is fine — sending cannot block (it is fire-and-forget into a channel), and apply work starts sooner.

**Apply before Advance**: `Advance(rd)` tells `RawNode` that this batch of work is done — it discards the messages, advances `stableTo`, and advances `appliedTo`. If we called `Advance` before apply and then crashed mid-apply, the state machine would have advanced past these entries and `nextEntries()` would never return them again. The entries would be silently skipped.

---

## Pending proposals and FIFO matching

`Propose()` blocks the caller until the proposed entry is applied:

```go
func (r *Replica) Propose(ctx context.Context, data []byte) error {
    if r.leadID.Load() != r.id {
        return errors.New("not the leader")
    }
    doneCh := make(chan error, 1)
    select {
    case r.propc <- proposalMsg{data: data, doneCh: doneCh}:
    ...
    }
    select {
    case err := <-doneCh:
        return err
    ...
    }
}
```

The `run()` goroutine receives from `propc`, appends to `pendingProps`, and calls `rn.Propose(prop.data)`. When the resulting log entry appears in `rd.Entries`, `handleReady` matches it back to the caller:

```go
for _, e := range rd.Entries {
    if len(r.pendingProps) > 0 && e.Data != nil {
        prop := r.pendingProps[0]
        r.pendingProps = r.pendingProps[1:]
        r.mu.Lock()
        r.pending[e.Index] = prop.doneCh
        r.mu.Unlock()
    }
}
```

The matching is FIFO: proposals are dequeued from `pendingProps` in the order they were submitted, and assigned to entries in `rd.Entries` in index order. This is safe because the leader assigns log indices in the order it receives proposals, and `rd.Entries` lists entries in index order.

The `pending` map (indexed by log index) holds the `doneCh` until the corresponding entry is applied:

```go
func (r *Replica) applyEntry(entry raft.Entry) {
    ...
    r.mu.Lock()
    if ch, ok := r.pending[entry.Index]; ok {
        ch <- applyErr
        delete(r.pending, entry.Index)
    }
    r.mu.Unlock()
}
```

When `applyEntry` signals `doneCh`, the blocked `Propose()` caller returns. The caller's write is now committed and applied.

---

## The applied index and crash recovery

After applying committed entries, `handleReady` persists the applied index:

```go
if len(rd.CommittedEntries) > 0 {
    last := rd.CommittedEntries[len(rd.CommittedEntries)-1]
    if err := r.storage.SaveApplied(last.Index); err != nil { ... }
}
```

The applied index is stored at `\x00raft/applied` in the engine. On restart, `NewRawNode` reads both the `HardState` (which contains `Commit`) and the persisted applied index:

```go
persisted, _ := storage.LoadApplied()
if persisted > hs.Commit {
    persisted = hs.Commit
}
rn.log.appliedTo(persisted)
```

Why is this separate from `HardState.Commit`? Because `SaveHardState` (step 1 in `handleReady`) advances `Commit` before the entries are applied (step 4). A crash between step 1 and step 4 would leave a node with `HardState.Commit = N` but no record of which entries through N were actually applied to the state machine. On restart, if we initialized `applied = committed`, we would skip those entries entirely — the state machine would be inconsistent with the log.

By persisting the applied index separately and initializing `applied` from the persisted value, a restarted node replays whatever gap exists between `applied` and `committed`. The entries get applied again, and the state machine catches up correctly.

---

## `Advance` and what it clears

```go
func (rn *RawNode) Advance(rd Ready) {
    if rd.SoftState != nil {
        rn.prevSoft = rd.SoftState
    }
    if !IsEmptyHardState(rd.HardState) {
        rn.prevHard = rd.HardState
    }
    if len(rd.Entries) > 0 {
        last := rd.Entries[len(rd.Entries)-1]
        rn.log.stableTo(last.Index, last.Term)
    }
    if len(rd.CommittedEntries) > 0 {
        last := rd.CommittedEntries[len(rd.CommittedEntries)-1]
        rn.log.appliedTo(last.Index)
    }
    rn.msgs = nil
}
```

`stableTo(index, term)` trims `l.unstable` — entries up to `index` are now in stable storage and no longer need to live in memory. `appliedTo(index)` advances `l.applied` so `nextEntries()` won't return those entries again. `prevSoft` and `prevHard` are updated so `HasReady()` doesn't report unchanged state as new work.

`rn.msgs = nil` clears the outbound queue. After `Advance`, `HasReady()` will only return true if something new has happened since this batch — new entries, new messages, a state change.

---

## Design choices & alternatives

### Why `RawNode` instead of embedding I/O in the state machine?

etcd's original Raft implementation was a pure state machine from the start, and DucklingDB follows the same pattern. The alternative — having the state machine call `conn.Write` and `file.Write` directly — would require the state machine to own connection pools and file handles, making it impossible to unit test without real infrastructure. CockroachDB's Raft implementation also separates the state machine from I/O via a similar ready loop pattern.

### Why single-goroutine run loop instead of concurrent I/O?

`handleReady` runs everything sequentially in the `run()` goroutine: persist HardState, persist entries, send messages, apply entries. A more aggressive implementation would parallelize the disk writes and the network sends. The tradeoff: parallelism saves latency on the critical path but requires careful coordination to maintain the ordering invariants. For DucklingDB, the sequential implementation is easier to reason about and the latency is acceptable for the educational goal.

### Why FIFO matching for pending proposals?

An alternative is to embed a sequence number in each proposal and match by sequence rather than queue position. FIFO is simpler: proposals arrive in order (single channel, single goroutine draining), and log indices are assigned in order by the leader. The two sequences align naturally. Sequence-number matching would be necessary if proposals could arrive from multiple goroutines or if the RawNode could reorder proposals, neither of which is true here.

### Why store `applied` as a separate key instead of inside `HardState`?

`HardState` has a precise meaning in the Raft protocol: `{Term, VotedFor, Commit}`. Adding `Applied` to it would couple an application-level concept (how far we've applied) to a protocol-level concept (what we've agreed on). More practically: `Commit` is owned by the Raft state machine. `Applied` is owned by the application that processes entries. They advance independently and at different times. Keeping them in separate storage keys reflects that separation.

---

## What's next

The ready loop is the bridge between the Raft state machine and the rest of the system. The final post in this series traces the complete write path — from a client calling `Propose` through Raft consensus and back — and surveys what M4 gives the system, what it deliberately omits, and how it connects to M3's networking infrastructure.
