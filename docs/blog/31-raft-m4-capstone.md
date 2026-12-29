# M4 Capstone — The Complete Write Path and What Consensus Gives Us

M4 is done. DucklingDB now runs a real Raft consensus protocol: a leader elected by randomized timeouts, log entries replicated to a quorum of followers, and committed writes applied to the MVCC engine — all wired together through M3's gRPC transport. This post traces the full write path from client to commit, examines the crash scenarios that the implementation handles, and surveys what M4 deliberately left out.

---

## The complete write path

A client submits a write. Here is every step it takes before the success response comes back:

```
Replica.Propose(ctx, data)
  │  checks leadID == r.id
  │  sends proposalMsg{data, doneCh} → r.propc
  │
  └─ run() goroutine receives from propc
       appends to pendingProps
       calls rn.Propose(data)
         └─ RawNode.Step(MsgProp{Entries: [{Data: data}]})
              leader assigns Term=rn.term, Index=lastIdx+1
              rn.log.append(entry)
              rn.matchIndex[rn.id] = lastIdx+1
              rn.bcastAppend()
                └─ sendAppend(follower1), sendAppend(follower2)
                     MsgApp{Index: prevIdx, LogTerm: prevTerm,
                            Entries: [entry], Commit: committed}
                     → r.msgs (collected by Ready())

  handleReady():
    SaveHardState(rd.HardState)        ← term, votedFor, commit to disk
    AppendEntries(rd.Entries)          ← log entry to disk
    pending[entry.Index] = doneCh      ← match proposal to log index
    sendFn(rd.Messages)                ← MsgApp over gRPC to followers

  Follower receives MsgApp:
    RawNode.Step(MsgApp)
      consistency check passes
      rn.log.append(entry)
      commitTo(min(m.Commit, lastIndex))
      send MsgAppResp{Index: lastIndex}

  Follower handleReady():
    AppendEntries(rd.Entries)          ← log entry to disk on follower
    sendFn([MsgAppResp])               ← response back to leader

  Leader receives MsgAppResp:
    RawNode.Step(MsgAppResp{Reject: false, Index: N})
      matchIndex[follower] = N
      nextIndex[follower] = N+1
      maybeAdvanceCommit()
        entry has term == rn.term ✓
        count(matchIndex >= N) >= quorum ✓
        rn.log.commitTo(N)

  Leader handleReady():
    (HardState.Commit advanced → SaveHardState again)
    rd.CommittedEntries = [entry]
    applyEntry(entry):
      proto.Unmarshal(entry.Data, &req)
      r.batch.Batch(ctx, &req)         ← write to MVCC engine
      ch <- nil                        ← signal doneCh
    SaveApplied(entry.Index)
    rn.Advance(rd)

Replica.Propose() unblocks:
  <-doneCh → nil
  returns nil to caller
```

From the client's perspective, the call blocks from `Propose` until the entry is applied. Behind the scenes, the data has been written to stable storage on the leader and at least one follower, committed by quorum acknowledgment, applied to the MVCC engine, and acknowledged.

---

## Crash scenarios and what survives

**Leader crashes after `SaveHardState` but before sending `MsgApp`**: the followers never received the entry. The new leader (elected by the remaining quorum) does not have this entry and it is never committed. The client's `Propose` call gets an error (context deadline or "replica stopped"). No data is lost from the system's perspective — the write was never acknowledged.

**Leader crashes after `sendFn(rd.Messages)` but before `AppendEntries`**: this seems dangerous — messages are on the wire but the entry isn't on the leader's disk. However, `Entries` in `rd` were derived from `rn.log.unstableEntries()`. If the leader restarts, it loads `HardState` from disk. The committed index in `HardState` was not yet advanced (the entry wasn't committed), so the entry is not expected to be present. The followers that received the `MsgApp` will include this entry in their log; when the new leader is elected (possibly one of those followers), the entry may survive if the new leader has it. This is the "entries replicated but not committed" case that Raft handles correctly — the new leader will either commit the entry or overwrite it, consistently.

**Leader crashes after `AppendEntries` and `sendFn` but before `SaveApplied`**: the entry is in the log on leader and quorum of followers, committed in `HardState`. On restart, `NewRawNode` loads `HardState.Commit = N` and `LoadApplied() = N-1`. `nextEntries()` returns the gap — the entry is re-applied. The MVCC engine applies it again. This is safe because MVCC writes are idempotent at the same timestamp: writing the same key/value/timestamp a second time produces the same result.

**Follower crashes and restarts**: on restart it reads `HardState` and the persisted applied index, reconstructs `RaftLog`, and starts receiving `MsgApp` from the leader. If it is behind, the leader's `MsgHeartbeatResp` handler detects `matchIndex[follower] < lastIndex` and initiates catch-up via `sendAppend`.

---

## The applied index as crash-recovery anchor

The separate `\x00raft/applied` key in storage is easy to overlook but is load-bearing:

```go
// On startup:
persisted, _ := storage.LoadApplied()
if persisted > hs.Commit {
    persisted = hs.Commit
}
rn.log.appliedTo(persisted)
```

`HardState.Commit` advances in step 1 of `handleReady` (before apply). If the node crashes between step 1 and step 4 (apply), it restarts with `Commit = N` but no record that the entries through N were applied. Without `SaveApplied`, those entries would be silently skipped — `applied` would be initialized to `committed`, and `nextEntries()` would return nothing. With `SaveApplied`, the gap between `persisted` and `hs.Commit` surfaces as unapplied entries, which `nextEntries()` will return in the next `Ready` batch.

---

## What M4 deliberately left out

### Snapshots

A new node joining the cluster cannot receive entries from the beginning of time — in a long-running cluster, the log may contain millions of entries. Snapshots let a leader send a compact representation of the state machine at a given log index, followed only by the entries after that index.

DucklingDB's M4 has no snapshot mechanism. A new node must be added to the cluster before any writes are made — it will catch up via normal log replication. This is a known limitation: `storage.FirstIndex()` always returns 1, so `sendAppend` will attempt to send from the very beginning if a follower is severely behind. For M4's educational scope, this is acceptable. Adding snapshots would require serializing the MVCC engine state, adding a `MsgSnap` message type, and handling the apply path on the receiving follower.

### Dynamic membership changes

Adding or removing nodes from a running cluster requires a joint consensus protocol (or the simpler single-server-at-a-time approach described in §6 of the Raft paper). Either approach requires careful handling of quorum transitions. DucklingDB's `peers` slice is static — set at startup, never changed. All M4 tests use a fixed three-node cluster.

### Range splits

CockroachDB's architecture splits the keyspace into ranges, each with its own Raft group. DucklingDB runs a single Raft group covering the entire keyspace. This simplifies M4 to focus on consensus correctness rather than the range split machinery (which requires coordinating two Raft groups, updating range descriptors, and distributing the descriptor change itself via a Raft write).

### Separate lease mechanism

In CockroachDB, the leaseholder and the Raft leader are not necessarily the same node. The leaseholder owns the "lease" for a range — it handles reads without going through Raft — while the Raft leader handles writes. The lease is a separate epoch-based mechanism (related to M3's liveness epochs).

In DucklingDB M4, `leader = leaseholder`. The leader check in `Propose` is `r.leadID.Load() != r.id`, and reads are handled by the same node that receives the write. This avoids the lease epoch complexity entirely. The gap: reads don't go through Raft, so they read directly from the MVCC engine on the current leader. This is safe as long as the leader is stable and we don't need read scalability across replicas.

---

## How M4 connects to M3

M3 gave every node a gRPC server, a connection pool, and a known peer list via gossip. M4 uses all of this directly.

`sendFn` in `Replica` delivers outbound Raft messages. In production, it looks up the peer's address from gossip and calls the gRPC `Batch` or (eventually) dedicated `RaftMessage` RPC. In tests, `sendFn` delivers messages in-process:

```go
sendFn: func(msgs []raft.Message) {
    for _, m := range msgs {
        replicas[m.To].Step(m)
    }
}
```

`Replica.Step(msg)` enqueues the message into `r.stepc`:

```go
func (r *Replica) Step(msg raft.Message) {
    select {
    case r.stepc <- msg:
    default:
        log.Printf("replica %d: stepc full, dropping message type=%d", r.id, msg.Type)
    }
}
```

`stepc` is a 64-message buffered channel. The `run()` goroutine drains it alongside proposals and ticks. Network messages and local ticks share the same serialized processing loop, which keeps the Raft state machine single-threaded and eliminates the need for any locking inside `RawNode`.

---

## Design choices & alternatives

### Why the `Ready` loop instead of direct I/O in the state machine?

The `Ready` pattern (borrowed from etcd) decouples what Raft decides from how those decisions are persisted and communicated. The state machine can be tested in complete isolation — hundreds of logical Raft steps can run in microseconds without touching any real I/O. The alternative (state machine calls `storage.AppendEntries` and `conn.Send` directly) would require the state machine to own I/O interfaces, making unit tests require either mocks of those interfaces or real storage and network. etcd's original `Raft` interface required `Storage` and `Transport` dependencies injected at construction; `RawNode` removes even those dependencies from the core type.

### Why a single range instead of a sharded keyspace?

Range splits require two Raft groups to coordinate simultaneously. Getting one Raft group correct is the M4 goal. Adding range splits would require solving: choosing a split key, creating the new range's Raft group, bootstrapping the new group's initial leader, transferring ownership of the right half of the keyspace, and updating range descriptor metadata — all while writes continue. That is a significant independent milestone. M4 proves the consensus mechanism; range management can build on top.

### Why no snapshots in M4?

Snapshots require the state machine to be serializable. The MVCC engine is an LSM tree with a full keyspace — serializing it means either a full scan (O(data)) or a checkpoint (engine-specific). Neither is trivial to implement. The M4 choice to omit snapshots sets a constraint (no new nodes after writes begin) but keeps the implementation focused on the consensus path.

### Why `leader = leaseholder`?

A separate lease mechanism adds a second form of authority in the cluster: the leader decides what's committed, but the leaseholder decides who can serve reads. Separating them enables read scalability (followers with leases can serve reads without touching the leader) but introduces a new correctness requirement: the leaseholder must be certain its data is not stale. This requires lease expiration tracking, lease transfer on leadership change, and careful interaction with the clock. For M4, collapsing these roles into one node (the Raft leader) gives correctness for free: the leader always has the most up-to-date committed state.

---

## What M5 will add

With M4 complete, DucklingDB has:

- **M1**: a durable sorted key-value engine
- **M2**: ACID transactions on top of MVCC
- **M3**: gRPC transport, gossip, and node identity
- **M4**: Raft consensus replicating all writes across a three-node cluster

What's still missing: range splits (M5 will tackle sharding the keyspace across multiple Raft groups), snapshots (allowing nodes to join running clusters), and read path scaling (serving reads from follower replicas with leases). Each of these builds directly on M4's foundation — the consensus machinery runs unchanged, and new capabilities layer on top.

For now: three nodes, one Raft group, all writes go through the leader, committed entries never lost. M4 is a working distributed database.
