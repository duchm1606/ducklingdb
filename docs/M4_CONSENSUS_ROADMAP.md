# M4 — Distributed Consistency (Raft): Implementation Roadmap

Step-by-step guide for **closing** DucklingDB's consensus layer. Unlike the M1–M3 roadmaps, this one is written *after* most of the code exists — M4 was built without a roadmap doc, and this document starts by establishing what is actually there before planning what is left.

> **Provenance.** This ordering is the reconciled output of two independent audits of `d268ed9` (a Lead audit and an independent Architect/Reviewer pass), not one reviewer's opinion. Where the two disagreed, the disagreement and its resolution are recorded in "Reconciliation notes" at the end — including the two findings the first audit missed entirely.

---

## How to Read This Document

Each step has:
- **Builds on** — prerequisite steps, and *why* they are prerequisites (not just convention)
- **SCOPE.md** — which feature IDs are covered
- **Concept** — the idea behind the component (why it exists)
- **What we build** — concrete types and functions
- **Files** — what to touch in `internal/`
- **Verify** — a **runnable command with an observable result**
- **Blog** — the matching entry in `docs/blog/`, where there is one

> **Acceptance convention for this milestone.** "The test passes" is not acceptance in this repo right now.
> - `TestSnapshotE2ELaggingFollowerRecovers` passed **3 of 6** bare runs and **0 of 6** under `-v` in one audit, and **4 of 8** bare in the other. Two full-suite runs of the same commit produced exit **1** and exit **0**.
> - `go test -race ./internal/raft/... ./internal/kv/kvserver/...` exits **1** with **6 `DATA RACE`** warnings.
>
> So a single green run proves nothing here. Every acceptance below is *N consecutive passes*, or *passes under `-race`*, or *passes under `-v`* (empirically the harsher condition). **Read exit codes from a file** — `$?` after a pipeline captures the pipe's last command, and a background-task notification in this environment reported "exit code 0" for a run whose real exit was 1.
>
> And acceptance is never a log line someone hopes exists — `SCOPE.md`'s own M4 checklist fails this test; see below.

---

## Step status (updated 2026-12-29)

Some of this roadmap has shipped. Recorded here so the document does not keep instructing work that is already committed.

| Step | State | Commit |
|------|-------|--------|
| S1 — LSM iterator concurrency contract | **Done** | `57f23e3` |
| S2 — `Replica` owns its engine | **Done** | `e70cb47` |
| S3 — Raft safety fixes | **Done, except `Entry.Type`** (heartbeat clamp, `leadID`, apply-error split landed; the entry-type field was deliberately left out of scope) | `a13203d`, `e70cb47` |
| S4 — PreVote + CheckQuorum | **Done** — `MsgPreVote`/`MsgPreVoteResp`, `StatePreCandidate`, lease-suppressed higher-term votes, leader step-down on quorum loss. Raft-level acceptance green: `TestPreVoteDoesNotDisruptLeader` + counterfactuals, 50× and 20× `-race`, 0 fail / 0 data race. E2E gate (`TestSnapshotE2ELaggingFollowerRecovers` 20/20 ±`-v`) deferred to the S4+S6 checkpoint. | `1af6212` |
| S5 — Collapse to one write path | **Done** | `3e2d55f` |
| S6 — Snapshot policy + transport sizing | **Done, decision C** — auto-snapshot trigger (D3), 64 MiB transport ceiling + loud send errors (D8b/D9), MsgSnap retry so a failed transfer never strands a follower (D8). Checkpoint gate `TestSnapshotE2ELaggingFollowerRecovers` **20/20 plain AND 20/20 `-v`**, recovery asserted via MsgSnap (mutation-verified). The "hold truncation until delivered" guarantee is **deliberately deferred** — same hazard closed via retry; blocked on a storage decoupling with a `Term(compactedIndex)` trap, tracked as `M4_REFACTOR_DEBT.md` D14, `TestTruncationBlockedUntilSnapshotDelivered` is a visible `t.Skip`. | `b026839` |
| S7 — Leader-only reads + typed redirect | **Done** (D-08) — typed `NotLeaderError` (leader id + gossip-resolved address) returned in the same shape by Batch and ExecSQL; leader-only reads (a follower redirects instead of serving stale local state, even when it holds the replicated value); `errReplicaNotReady` unified to `codes.Unavailable` on both paths; redirect-following `internal/client` wired into the REPL. Built on a new real-transport **Peers** cluster harness (`peers_cluster_test.go`) — the first test of the M3↔M4 gRPC seam; MsgPreVote/MsgPreVoteResp confirmed surviving `raft_convert`. | `5a19898`, `dc57d29`, `4d1c25b` |
| S8 — Verification list over real gRPC | **Done** — `internal/server/cluster_test.go` (failover, convergence, identity across snapshot and restart, quorum restart without the seed) and `cmd/ducklingdb/crash_test.go` (SIGKILL every node, twice). Writing it exposed the defects listed under "What S8 found" | branch `close-m4` |

Also landed, from the post-implementation review rather than from a numbered step: `LastIndex` caching (`bb28036`), and a set of correctness fixes to the above (peer-resolution retry, mixed-batch rejection, refcount floor, `Node.Stop` stopping the Replica, snapshot index chosen on the loop).

**Gate methodology (added after the S7/D-08 diagnosis — see `M4_REFACTOR_DEBT.md` D16).** The per-test isolated `-count=N` gates below are necessary but **not sufficient** for Raft/timing steps: a flake that only surfaces under cross-package contention is invisible to any isolated run (proven — `TestFailedSnapshotLeavesFollowerRecoverable` is 20/20 isolated yet failed under `go test ./...`). For S4–S8, acceptance must also include a **repeated full-suite** run (e.g. `go test ./... -count=3`).

### What S8 found

Each of these passed the S1–S7 gates. All are fixed, and each has a test that failed before the fix unless noted.

| Defect | Effect |
|--------|--------|
| Snapshots carried node-local keys (node ID, cluster ID, liveness) | A follower that caught up by snapshot came back after its next restart as the leader's NodeID. Local state now lives under `keys.Local` and is excluded by construction |
| Followers acknowledged and committed up to `lastIndex()` instead of what the message covered | The leader could count a divergent tail towards a quorum |
| Any overlapping `MsgApp` truncated the log | A delayed duplicate discarded entries already acknowledged |
| A persisted conflicting suffix was never deleted, and was preferred over the entries replacing it | Overwritten commands could be applied |
| `votedFor` was cleared on contact from a leader of the same term | A node could vote twice in one term after a restart |
| Votes and acks from earlier terms were counted | Possible election without a quorum |
| Proposals were matched to log entries by arrival order (D7) | A client could be told a command succeeded that was never replicated |
| Leader reads did not confirm leadership | A partitioned leader served stale reads until CheckQuorum fired. Reads now use ReadIndex |
| Failures to persist Raft state were logged and ignored (D2; listed as fixed under S3, but was not) | The replica now takes itself out of service. No test |
| Every key written cost two fsyncs on the Ready loop | Heartbeats stalled and healthy leaders were deposed: term 26 after 45 s of ordinary inserts. **This answers D15.** A command is now one atomic batch. Measured, not covered by a test |
| Members gossiped only with the seed, and waited for every member before starting | Losing the seed early, or restarting two of three nodes, left a live quorum unable to form |
| Appends after a torn WAL record were unreachable on the next replay; batches could be half replayed | Loss of acknowledged writes on a second crash |

**The two sections below were written against `d268ed9`, before any of that landed.** They are kept as the original audit record; read the table above for current state.

---

## Where M4 actually stands today (audited 2026-09-05 against `d268ed9`)

`go build ./...` → **0**. `go vet ./...` → **0**. `go test ./... -count=1` → **1**. `go test -race` → **1**, 6 races.

| ID | Feature | Status | Evidence |
|----|---------|--------|----------|
| M4.1 | Raft state machine | **Built; 3 defects in the untested region** | `internal/raft/raft.go`; six tests. See S3 |
| M4.2 | Raft log | **Done, genuinely covered** | `log.go`; 10 tests at `log_test.go:93-202` |
| M4.3 | Ready loop | **Built, thinly tested** | `raft.go` `Ready`/`Advance` |
| M4.4 | Log storage (LSM) | **Done, genuinely covered** | `storage.go`; `storage_test.go` + `snapshot_test.go:10-139` |
| M4.5 | Raft gRPC transport | **Built, ZERO tests** | `node.go:164,230`; no test references `RaftService`, `sendRaftMessages`, or the `raftMessageToProto` converters |
| M4.6 | Replica / Ready loop | **Built, one happy-path test** | `replica.go`; only `TestReplicaProposalApplied` (`replica_test.go:51`) |
| M4.7 | Apply layer | **Built; errors swallowed, no entry types** | `replica.go:291-309` |
| M4.8 | Write path through Raft | **Scaffolding — three live bypasses** | See S5 |
| M4.9 | Leader-only reads | **Absent** | `executor.go:44` — "Reads (SELECT) always use the local engine" |
| M4.10 | Fixed membership startup | **Built, ZERO tests** | `node.go:185-228`; `Peers:` appears once in the whole tree, at `cmd/ducklingdb/main.go:89` |

**Snapshots (ahead-of-scope work).** Mechanism complete and unit-tested, but `CreateSnapshot` (`replica.go:268`) has **no non-test caller**. So the log never truncates, `firstIndex()` never advances, and the `MsgSnap` branch in `sendAppend` (`raft.go:139-154`) is **unreachable in production**. The honest ledger entry is *"snapshot mechanism done; snapshot policy absent; e2e unproven"* — not "ahead of plan".

**The `SCOPE.md` M4 verification checklist is 0/6 provable**, and item 1 is unsatisfiable as written: it requires a `[raft] became leader` log line that **does not exist in the source** (the only `[raft]` logs are `node.go:189/192/203`). S8 replaces it with runnable equivalents.

---

## Scope: what "closing M4" means here

`SCOPE.md`'s M4 **excludes** dynamic membership (`SCOPE.md:290`), range splits (`:289`), and any lease mechanism (`:292`). Ranges and Range Leases sit at **M5+** in its Scope Boundaries table.

Both audits independently concluded that **ConfChange should stay out of M4**: none of the six verification bullets need dynamic membership — "kill the leader" and "restart the node" both work with a static peer list. So this roadmap closes M4 as scoped in **S1–S8**, and treats ConfChange/Ranges as the next milestone edge rather than smuggling them in.

The one thing taken early from that future work is the `Entry.Type` field (S3) — for log-format stability, not for the feature.

---

## Dependency Graph

```
S1 (LSM iterator concurrency contract)      ← everything else adds concurrency on top
  └─▸ S2 (Replica owns its engine)
        └─▸ S3 (Raft safety fixes + Entry.Type)
              └─▸ S4 (PreVote/CheckQuorum)   ← makes later acceptance readable
                    └─▸ S5 (One write path)
                          └─▸ S6 (Snapshot policy + transport sizing)
                                └─▸ S7 (Leader-only reads + typed redirect)
                                      └─▸ S8 (SCOPE.md checklist over real gRPC)
                                                        ══ M4 CLOSED ══
```

---

## S1 — Give `storage.Iterator` a concurrency contract

| | |
|---|---|
| **Builds on** | nothing — this is position zero |
| **SCOPE.md** | none. This is an **M1 defect that only becomes reachable at M4** |

### Concept

`NewIterator()` (`lsm.go:178-184`) takes `RLock`, binds the **live** memtable, releases the lock, and returns. Every subsequent `Seek`/`Next`/`Key` then runs unsynchronized against `Put`/`Delete` mutating the same skiplist under `Lock` (`lsm.go:106,163`). Verified:

```
Write  lsm/memtable.go:129 insertNode ← lsm.go:115 Put ← raft/storage.go:181 AppendEntries
                                      ← kvserver/replica.go:177 handleReady ← replica.go:137 run()
Read   (concurrent iterator on the same skiplist)
```

Worse than the race itself: on flush, `lsm.go:228` swaps `e.mem` and `closeAllReaders()`/compaction can close SSTable readers an in-flight iterator still holds.

**Why position zero, and not "cleanup later":** M4 is the first milestone where the engine gets genuinely concurrent access. M1/M2 were effectively single-goroutine, so this was latent. Every remaining M4 item increases the exposure — leader reads served concurrently with applies, a snapshot trigger that iterates the engine from the Ready loop, and `LSMLogStorage.LastIndex`/`Compact` which also call `NewIterator`. Building any of them first means building on a broken contract and reworking all of them afterwards.

`SCOPE.md`'s gap analysis had no entry for this, because a milestone-scoped gap table structurally cannot see an M1 defect that only detonates at M4.

### What we build

A defined observation contract — the cheapest correct shape is a **refcounted immutable memtable + versioned level set**, so an iterator pins the versions it opened with and flush/compaction cannot free them underneath it.

**Files**: `internal/storage/lsm/lsm.go`, `memtable.go`, `iterator.go`, `internal/storage/engine.go` (document the contract on the interface)

### Verify

```bash
go test -race ./internal/storage/... -run TestIteratorStableUnderConcurrentWrites -count=20; echo "EXIT=$?"
#   N writer goroutines on Put/Delete while M readers hold long-lived iterators.

go test -race ./internal/... -count=1 > /tmp/race.txt 2>&1; echo "EXIT=$?" >> /tmp/race.txt
grep -c "WARNING: DATA RACE" /tmp/race.txt    # must be 0 (currently 6)
```

### Blog

`docs/blog/32-lsm-iterator-concurrency.md` — why a lock that is released before the data is read is not a lock, and why M1's single-goroutine assumption expired at M4.

---

## S2 — `Replica` owns its engine

| | |
|---|---|
| **Builds on** | S1 |
| **SCOPE.md** | M4.6 |

### Concept

`CreateSnapshot` (`replica.go:268`) reads `r.rn`, `r.batch.Engine()` and `r.storage` **from the caller's goroutine**, while `run()` (`replica.go:127`) mutates all three. Confirmed by `-race`:

```
Read   raft.(*RawNode).Applied()      raft.go:416   ← caller goroutine
Write  raft.(*RaftLog).appliedTo()    log.go:249    ← Advance() ← replica.go:213 handleReady
```

The comment at `replica.go:262-267` claims "CreateSnapshot runs on the same goroutine [as the Ready loop]". **That is false today** — there is no such caller, and the race detector contradicts it. Fixing this before S6 matters because S6 is what finally *does* call `CreateSnapshot`; changing its signature afterwards means rewriting the caller.

### What we build

A command channel into `run()`, so every `Replica` operation touching `rn`/`storage`/engine executes on the Ready-loop goroutine. `CreateSnapshot` becomes a request posted to that channel.

**Files**: `internal/kv/kvserver/replica.go`

### Verify

```bash
go test -race ./internal/kv/kvserver/ -count=5; echo "EXIT=$?"
#   the Applied/appliedTo trace must be gone.
grep -n "r\.rn\.\|r\.storage\.\|r\.batch\." internal/kv/kvserver/replica.go
#   observable check: no exported method touches these outside run().
```

Delete or correct the false comment at `replica.go:262-267` as part of this step.

---

## S3 — Raft safety fixes (+ `Entry.Type`)

| | |
|---|---|
| **Builds on** | S2 |
| **SCOPE.md** | M4.1, M4.7 |

### Concept

Three defects sit in the region no test reaches. The first is a genuine **Raft safety violation**, not a style issue.

**(a) Unsafe heartbeat commit.** `bcastHeartbeat` sends the leader's commit index to *every* peer unconditionally:

```go
// internal/raft/raft.go:115-119
rn.send(Message{Type: MsgHeartbeat, To: id, Term: rn.term, Commit: rn.log.committed})
```

and the receiver advances commit with **no log-match check**:

```go
// internal/raft/raft.go:365
rn.log.commitTo(min64(m.Commit, rn.log.lastIndex()))
```

etcd/raft sends `min(pr.Match, committed)` precisely to prevent this. Failure scenario: follower F was partitioned holding uncommitted term-3 entries up to index 12; leader L (term 5) has `committed=10`. F's `lastIndex()` is 12, so F commits to 10 — but F's entries 4..10 are the stale ones L is about to overwrite. **F applies the wrong entries to its state machine.**

**(b) `leadID` set on vote grant.** `raft.go:273` does `rn.leadID = m.From` when granting a vote. `leadID` is surfaced by `Replica.Lead()` (`replica.go:88`), which gates `Propose` (`replica.go:94`) and produces the client-facing `"leader is node %d"` (`node.go:361`). Because `bcastRequestVote` skips self (`raft.go:96`), a node can never wrongly believe *itself* leader — so this is **misdirection, not split-brain**: a follower that voted for a candidate which then lost will point clients at a non-leader until the next MsgApp.

**(c) Errors swallowed on the Ready path.** Apply errors are logged and dropped (`replica.go:296-302`) — a deterministic apply failure on one replica advances `applied` anyway via `Advance` (`raft.go:491`) and **the replicas silently diverge**. Likewise a failed `SaveHardState` (`replica.go:155`) or `AppendEntries` (`replica.go:177`) only logs, then execution continues to send messages and apply entries — acknowledging state that was never persisted.

**Also here: add `Entry.Type`.** `Entry` (`message.go:50-55`) is `{Term, Index, Data}` with `Data == nil` overloaded to mean no-op (`replica.go:293`). Entries persist as **JSON** (`storage.go:132,144`), so adding a `Type` field is *additive* — old records decode with `Type == EntryNormal` and no log rewrite is needed. It costs one field today and avoids an awkward format change later.

> **Test-harness caveat that makes these reachable.** `testNetwork.deliverReady` (`raft_test.go:29`) persists `rd.Entries` but **never persists `rd.HardState`** — so no test in `internal/raft` can currently catch a persistence-ordering or term-durability bug. Fixing the harness is part of this step.

### Verify

```bash
go test ./internal/raft/ -run TestHeartbeatDoesNotCommitUnmatchedEntries -count=20 -v
```

The acceptance bar is specific: **the new test must fail against today's `raft.go` and pass after the fix.** A test that only ever passes proves nothing. Same for:

```bash
go test ./internal/raft/ -run TestVoteGrantDoesNotSetLeadID -count=20
go test ./internal/kv/kvserver/ -run TestApplyErrorDoesNotAdvanceApplied -count=20
```

### Blog

`docs/blog/33-raft-part5-commit-index-safety.md` — why `min(matchIndex, committed)` is not an optimization, with the divergence scenario traced.

---

## S4 — PreVote + CheckQuorum

| | |
|---|---|
| **Builds on** | S3 |
| **SCOPE.md** | M4.1 |

### Concept

There is no PreVote or CheckQuorum anywhere in the tree. A partitioned node campaigns on every election timeout and inflates its term (`raft.go:195`). On heal, its `MsgVote` at the inflated term forces the sitting leader to step down (`raft.go:247-251`), `becomeFollower` nils `nextIndex` (`raft.go:184-185`), and whichever node wins the re-election resets `nextIndex` (`raft.go:212`).

**Why this is a prerequisite and not the usual deferrable optimization:** two of the six bullets in `SCOPE.md`'s M4 "Verification" checklist are "kill the leader → new leader → writes resume" and "restart killed node → rejoins as follower". Both are *exactly* the scenario where a returning node's term bump disrupts a healthy leader. Without PreVote those two bullets are **non-deterministic** — and you cannot close a milestone on a checklist whose items pass or fail by timing. That converts PreVote from an optimization into a prerequisite for being able to declare M4 done at all.

It is also the leading explanation for the e2e flake: only the *original* leader compacted its log, so if the re-election is won by the other up-to-date node, that node still holds the full log, serves the lagging follower plain entries, and the follower catches up **without ever installing a snapshot** — the data assertions pass and only `snapshot_e2e_test.go:223` fails, which is exactly the observed signature.

> **Uncertainty, stated.** Neither audit instrumented this (D-01 forbade writes), and both converged on it by mechanism plus the failure signature rather than by direct observation. Confidence is high in the *conclusion* (no snapshot policy + no PreVote), lower in this being the *sole* mechanism. Resolve it while doing S4 by logging the elected leader ID and every MsgSnap send.

### What we build

```go
// internal/raft/message.go
MsgPreVote, MsgPreVoteResp     // probe at term+1 WITHOUT setting rn.term

// internal/raft/raft.go
func (rn *RawNode) becomePreCandidate()   // no term++, no votedFor write
```

### Verify

```bash
go test ./internal/raft/ -run TestPreVoteDoesNotDisruptLeader -count=20 -v
#   partition one follower for 10× the election timeout, heal → assert the
#   leader's TERM IS UNCHANGED and leadership did not move.
```

### Blog

`docs/blog/34-raft-part6-prevote.md` — how a flaky test led back to a protocol gap. "Design choices & alternatives": PreVote vs. CheckQuorum vs. leader leases.

---

## S5 — Collapse to one write path (M4.8, for real)

| | |
|---|---|
| **Builds on** | S4 — this step's tests involve real elections, which are only stable once PreVote lands |
| **SCOPE.md** | M4.8 |

### Concept

`SCOPE.md:305` says the Raft path "*replaces* the current direct-MVCC write path". It does not. **Three live bypasses:**

1. `nodeServer.Batch` (`node.go:340-342`) writes straight to the local engine — no Raft, no leader check. This is the public `Internal.Batch` gRPC: any client, any node, any key.
2. `node.go:180` — the replica is only created when `len(n.peerAddrs) > 0`, so single-node runs have no Raft at all.
3. `node.go:186-206` — `startRaftReplica` waits up to **10 seconds** for peer IDs in a goroutine. Until it returns, `getReplica()` is nil and `ExecSQL` falls through to `executor.New(...)` (`node.go:374`). **A client connecting in the first seconds of a 3-node cluster writes unreplicated data that the Raft log then overwrites.**

The dual path is structural, not accidental: two `BatchHandler`s exist over one engine (`node.go:150`, `node.go:196`), and `BatchSender` is documented as "nil = write directly to engine" (`executor.go:20-22,36`).

**This must precede S7 (leader-only reads).** Leader-only reads is a front door; while `Internal.Batch` still writes unreplicated one RPC below, the back wall is missing. And if you put the leader check where the existing one is (`node.go:361`), you will move it again when the write path collapses. Collapse first, add the check once, in the right place.

**Two defects to fix here rather than leave behind:**
- **Proposal↔index matching is positional.** `handleReady` binds proposals to indices by FIFO position over `rd.Entries` (`replica.go:181-189`), and nothing clears `pendingProps`/`pending` on loss of leadership — a stale proposal can be bound to an unrelated replicated entry's index, and the map leaks. Carry a proposal ID in the entry envelope instead (the `Entry.Type` work in S3 makes this natural).
- **Three currently-green tests assert the pre-Raft behaviour** — `server_test.go:156`, `server_test.go:193`, `integration_test.go:78` all assert a `Batch` Put succeeds via the non-replicating path. They pass today and are evidence *against* replication; they must be rewritten as part of this step, not after it.

### Verify

```bash
go test ./internal/server/ -run TestBatchWriteReplicatesToAllNodes -count=10 -v
go test ./internal/server/ -run TestFollowerRejectsBatchWrite -count=10 -v

# Observable structural check — no reachable non-Raft write in server-mode code:
grep -n "mvcc.MVCCPut\|mvcc.MVCCDelete" internal/sql/executor internal/server -r
```

### Blog

`docs/blog/35-raft-part7-every-write-through-consensus.md` — the moment the KV API stops being single-node, and why three green tests had to be deleted to get there.

---

## S6 — Snapshot policy + transport sizing

| | |
|---|---|
| **Builds on** | S1 (engine iteration), S2 (signature), S4 (leadership stability) |
| **SCOPE.md** | extends M4.4/M4.6 |

### Concept

Snapshots have no trigger, so the log grows without bound and the `MsgSnap` branch is dead code. Adding a trigger exposes two things that are currently masked:

- **`sendAppend` silently strands a follower.** `raft.go:144-148` returns and does nothing when the follower is below `firstIndex` and no snapshot exists — no error anywhere. Unreachable today only because nothing compacts; **live the moment a trigger lands.** These must ship together.
- **A 4 MiB silent ceiling.** `internal/rpc/server.go:21` and `context.go:18` set no `MaxRecvMsgSize`/`MaxCallRecvMsgSize`, so the gRPC default applies. A snapshot is the whole engine serialized in memory (`snapshot.go:37`). Past 4 MiB `MsgSnap` fails — and the error is discarded entirely at `node.go:253` (`_, _ = client.Step(...)`). Result: a silent, permanent follower stall.

- **Compaction happens before the snapshot is delivered.** `createSnapshotOnLoop` calls `SaveSnapshot` and then `Compact(appliedIndex)` in the same breath, so the log entries a lagging follower still needs are discarded the instant the snapshot exists locally — before anything has been shipped to that follower, and regardless of whether shipping later succeeds. If the transfer then fails (see the 4 MiB ceiling directly above, whose error is discarded), the follower ends up with **neither a snapshot nor a log to catch up from**, and `sendAppend` strands it silently. The two bullets above compound here rather than being independent.

  > **Prior art** *(from a Supervisor lookup via deepwiki against `cockroachdb/cockroach`; deepwiki is no longer reachable from this session, so this has not been independently verified by the Lead — treat the mechanism as a design lead to check, not as a cited fact.)* CockroachDB reportedly guards this with `addSnapshotLogTruncationConstraint`, which pins the `RaftAppliedIndex` and blocks log truncation until the snapshot has actually been delivered. The ordering constraint is the point, not the exact API.

  This is also the product-side counterpart to a measurement problem already hit in this repo: the snapshot-content assertion in `TestCreateSnapshotRoutesThroughReadyLoop` first failed because its helper read the log *after* `createSnapshotOnLoop` had compacted it away. That was fixed on the test side, by recording each key's applied-watermark bound before proposing. The same eager compaction is a real defect on the product side, and this step is where it gets fixed properly.

### Verify

```bash
go test ./internal/kv/kvserver/ -run TestLogCompactsAutomatically -count=5 -v
#   propose past the threshold → FirstIndex() advances with no explicit
#   CreateSnapshot call in the test.

go test ./internal/kv/kvserver/ -run TestTruncationBlockedUntilSnapshotDelivered -count=20 -v
#   new test: create a snapshot for a lagging follower, hold the transport so
#   delivery cannot complete → assert FirstIndex() has NOT advanced past the
#   entries that follower still needs. Then let delivery finish → assert
#   truncation proceeds. Must fail against today's createSnapshotOnLoop, which
#   compacts unconditionally.

go test ./internal/kv/kvserver/ -run TestFailedSnapshotLeavesFollowerRecoverable -count=20 -v
#   force MsgSnap to fail (oversized payload, or a transport that drops it) →
#   assert the follower still catches up afterwards rather than stalling.

go test ./internal/kv/kvserver/ -run TestSnapshotE2ELaggingFollowerRecovers -count=20    # 20/20
go test ./internal/kv/kvserver/ -run TestSnapshotE2ELaggingFollowerRecovers -count=20 -v # 20/20
```

`-v` must be part of the gate: it is empirically the harsher condition (0/6 vs 3/6 when first measured; 11/20 bare on a later n=20 run). The test must also assert the follower recovered **specifically via MsgSnap**, not incidentally via MsgApp — otherwise it passes for the wrong reason, which is precisely how it fails today. Plus: a >4 MiB snapshot transfers successfully or fails **loudly**.

### Blog

`docs/blog/36-raft-part8-log-truncation.md` — why a log that never truncates is a bug even when everything "works".

---

## S7 — Leader-only reads + structured redirect (M4.9)

| | |
|---|---|
| **Builds on** | S5 |
| **SCOPE.md** | M4.9 |

### Concept

The last genuinely missing M4 feature. A follower serves stale reads today: SELECT reads the local engine unconditionally (`executor.go:220,229`), and `Internal.Batch` Get/Scan has no check (`node.go:340`). The single guard in the tree is on the SQL *write* path (`node.go:361`) and is an unstructured `fmt.Errorf` string with **no address**, so no client can act on it — while M4.9 requires the caller to "retry against the leader's address (learned via gossip)".

**One condition currently has two different shapes.** After the write path was collapsed, "this node is not the leader" can reach a client two ways:

- `Batch` → `Propose` → a bare `errors.New("not the leader")` in `replica.go`, carrying no leader identity at all;
- `ExecSQL` → its sender → `fmt.Errorf("not the leader (leader is node %d)", …)` in `node.go`, carrying an ID but not an address.

Neither is machine-readable, and the two disagree about how much they even say. Unifying them is part of this step, not a follow-up.

> **Prior art** *(from a Supervisor lookup via deepwiki against `cockroachdb/cockroach`; deepwiki is no longer reachable from this session, so the Lead has not verified this independently — treat it as a design lead, not a citation.)* CockroachDB reportedly returns a structured `NotLeaseHolderError` carrying the leaseholder's identity, which is what lets a client redirect rather than guess. The shape below follows that idea, adapted to M4's leader-is-leaseholder simplification.

### What we build

```proto
// internal/proto/api.proto
message NotLeaderError {
  uint64 leader_node_id = 1;
  string leader_address = 2;   // resolved via gossip; empty if unknown
}
```

One gate used by **both** the read and write path, returned from both `Batch` and `ExecSQL` in the **same** shape, plus a client-side retry helper.

Note this also settles an inconsistency introduced when writes moved onto Raft: `Batch` currently reports a deterministic request failure in-band as `resp.Error` (restored deliberately), while `ExecSQL` reports failures in `SQLResponse.Error`, and `errReplicaNotReady` surfaces as a transport error from one and an in-band error from the other. Pick one convention here and apply it to both entry points.

> **Honest limitation to document, not hide.** Gating reads on "am I the Raft leader" is **not linearizable** on its own — a deposed leader can still believe it leads, and after S3(b) it will at least stop misreporting *others* as leader, but the stale-leader window remains. Real linearizable reads need ReadIndex or lease expiry, which `SCOPE.md` defers past M4. Say so in the blog rather than implying M4 reads are linearizable. Relatedly, `tscache` exists but is wired only into `internal/kv/txn` — the "leader = leaseholder" simplification (`SCOPE.md:63`) has no mechanism behind it yet.

### Verify

```bash
go test ./internal/server/ -run TestFollowerRejectsReadWithLeaderAddress -count=10 -v
#   typed error carries a DIALABLE address; a client helper follows the
#   redirect and returns the correct value.
go test ./internal/server/ -run TestNoStaleReadFromFollower -count=5 -v

go test ./internal/server/ -run TestNotLeaderErrorShapeIsIdenticalOnBothPaths -count=10 -v
#   drive the same not-the-leader condition through Batch and through ExecSQL
#   and assert both return the SAME typed error with the same populated
#   fields. Must fail today: one path returns a bare string with no leader
#   identity, the other a formatted string with an ID but no address.
```

### Blog

`docs/blog/37-raft-part9-leader-reads-and-redirects.md` — "Design choices & alternatives": leader-only reads vs. ReadIndex vs. leases vs. follower reads.

---

## S8 — `SCOPE.md`'s verification list, over the real transport

| | |
|---|---|
| **Builds on** | S1–S7 |
| **SCOPE.md** | M4.5, M4.10, and all six M4 Verification bullets |

### Concept

`Peers:` appears **once in the entire tree** (`cmd/ducklingdb/main.go:89`). No test constructs a `NodeConfig` with `Peers` set, so `startRaftReplica`, `waitForPeerIDs`, `sendRaftMessages`, `raftServiceServer.Step`, the proto converters, and the Raft-routed `ExecSQL` sender are **all** unexercised. Every Raft test to date uses the in-process `testTransport` — so "DucklingDB replicates via Raft" has never been demonstrated over gRPC.

The central claim of M4 — kill the leader, the cluster keeps its data and resumes writes — **has no test at all today.**

### What we build

All six bullets as Go tests with `NodeConfig{Peers: ...}` and the real transport, plus a proto round-trip test (a dropped field in `raftMessageToProto` is currently silent), plus `node.go:233`'s unbounded per-message goroutine fan-out bounded.

```go
func TestThreeNodeRaftElectsLeaderOverGRPC(t *testing.T)  // replaces the log-line criterion
func TestLeaderFailoverNoDataLoss(t *testing.T)
func TestRestartedNodeCatchesUpViaSnapshot(t *testing.T)
func TestHundredKeysConvergeAcrossNodes(t *testing.T)     // full engine compare, not spot keys
```

### Verify

```bash
go test -race -count=5 ./internal/server/... ./internal/kv/kvserver/... ./internal/raft/... > /tmp/s8.txt 2>&1
echo "EXIT=$?" >> /tmp/s8.txt      # must be 0, read from the file
```

The 100-key bullet compares **full engine state across all three nodes byte-for-byte**, not spot keys. Then update `SCOPE.md`'s M4 Verification list to cite these test names instead of the nonexistent log line.

### Blog

`docs/blog/38-raft-m4-capstone-revised.md`, **and correct `31-raft-m4-capstone.md`**, whose line 109 ("no snapshot mechanism", "`FirstIndex()` always returns 1") is false as of `d268ed9` — `storage.go:70-82` returns `snap.Index + 1`.

---

## What comes after

**ConfChange + up-replication** (`SCOPE.md` G2/G5) is the natural next milestone edge — the `Entry.Type` groundwork lands in S3. Then **M5**: ranges, leases, distributed transactions (TxnCoordSender, latch manager, lock table). Then **M6**: SQL completeness and pgwire.

---

## Summary Table

| Step | Component | SCOPE IDs | Package |
|------|-----------|-----------|---------|
| S1 | LSM iterator concurrency contract | — (M1 defect, M4-reachable) | `internal/storage/lsm` |
| S2 | `Replica` owns its engine | M4.6 | `internal/kv/kvserver` |
| S3 | Raft safety fixes + `Entry.Type` | M4.1, M4.7 | `internal/raft` |
| S4 | PreVote + CheckQuorum | M4.1 | `internal/raft` |
| S5 | Collapse to one write path | M4.8 | `internal/server`, `internal/kv/kvserver` |
| S6 | Snapshot policy + transport sizing | M4.4, M4.6 | `internal/kv/kvserver`, `internal/rpc` |
| S7 | Leader-only reads + typed redirect | M4.9 | `internal/kv/kvserver`, `internal/sql/executor` |
| S8 | Verification list over real gRPC | M4.5, M4.10, M4 Verification | `internal/server` |

---

## Reconciliation notes

Two independent audits of `d268ed9`. Where they differed:

**Adopted from the independent audit — findings the first audit missed entirely:**
- **The LSM iterator race (now S1).** Not in `SCOPE.md`'s gap table and not in the first audit. Independently re-verified: `go test -race` exits 1 with 6 `DATA RACE` warnings. It is an M1 defect that only becomes reachable at M4, and it outranks every feature item.
- **The unsafe heartbeat commit (now S3a).** A genuine Raft safety violation at `raft.go:115-119` + `raft.go:365`. Independently re-verified by reading both sites: there is no per-peer `matchIndex` clamp and no log-match check. The first audit read the same file and did not catch it.
- The 4 MiB gRPC ceiling, the 10-second startup window where writes bypass Raft, and the `raft_test.go:29` harness gap (HardState never persisted).

**Held from the first audit:**
- **Three green tests encode the pre-Raft behaviour** (`server_test.go:156,193`, `integration_test.go:78`). The second audit found the bypass but not that existing passing tests actively assert it — they must be rewritten *as part of* S5.
- **`SCOPE.md:314`'s acceptance criterion names a log line that does not exist.**
- The `sendAppend` silent-strand hazard (`raft.go:144-148`) becoming live the moment compaction lands — hence S6 ships both together.

**Genuine disagreement, resolved:**
- *Ordering of PreVote.* The first audit put it first (determinism unblocks all acceptance); the second put it fifth (correctness before liveness). **Resolved at S4** — after the safety fixes, before the write-path work. The deciding argument is the second audit's: S1–S3 have self-contained acceptance (`-race` clean, deterministic unit tests) that does not depend on the flaky e2e path, so determinism is not needed until S5's tests start involving real elections. The first audit's ordering would have left the corruption risk sitting under three more steps.
- *Cost of adding `Entry.Type` later.* The second audit called it "a breaking change to persisted logs"; that is not right — entries persist as JSON (`storage.go:132,144`), so the field is additive and old records decode as `EntryNormal`. **The recommendation still stands** (add it in S3), just for format-hygiene reasons rather than migration risk.
- *How to read the snapshot work.* `SCOPE.md:402` records it as being "ahead of plan". Both audits ended up rejecting that framing: mechanism without policy, an unreachable branch, a silent size ceiling, and a ~50% flaky e2e is **debt, not credit**.

**Where both agreed independently:** ConfChange stays out of M4; the `Batch` bypass is the structural blocker; leader-only reads must come after the write path collapses; and "the suite passes" is not acceptance evidence in this repo.
