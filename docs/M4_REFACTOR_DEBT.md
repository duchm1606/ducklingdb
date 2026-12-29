# Refactor Debt — ranked (audited 2026-09-05 against `d268ed9`)

> **Status 2026-12-30:** Tiers 0 and 1 are closed, as are D8b, D8c, D9, D9b, D13 and D15 (see "What S8 found" in `M4_CONSENSUS_ROADMAP.md`), and with M5 also D11, D12, D14 and both Tier 3 items. D10 is deliberate: Raft repeats what matters. Still open: D16.

Companion to `M4_CONSENSUS_ROADMAP.md`. Every item was found by reading code and running the suite, and cites `file:line`.

**Ranking** is impact × effort, where *impact* is "what breaks, and how quietly", and *effort* is a rough size for a single developer on a learning project.

The splits that matter:
- **Tier 0 — two data-corruption risks.** Fix before anything else, including before the work that makes the suite readable.
- **Tier 1 — must land before more M4 is built on top**, because each item either makes test evidence unreadable or lets a defect hide.
- **Tier 2 — real debt, safe to carry.**
- **Tier 3 — two well-known limitations that should NOT be fixed now**; fixing them early is throwaway work.

This list is the reconciled output of two independent audits. **Tier 0 was missed entirely by the first pass** and found by the second; both items were then re-verified directly before being ranked here.

The single most useful thing on this page: **two well-known limitations should NOT be fixed now** — see Tier 3. Fixing them early is throwaway work.

---

## Tier 0 — Data-corruption risks. Fix before anything else

Both were found by the independent audit pass and **missed by the first pass**; both were then re-verified directly. They outrank every feature item on the M4 list, and neither appears in `SCOPE.md`'s original gap table.

| # | Debt | Impact | Effort | Score | Evidence |
|---|------|--------|--------|-------|----------|
| D0a | **`DATA RACE` — the LSM iterator has no concurrency contract** | **Highest.** Unsynchronized concurrent access to the memtable skiplist; plus flush can swap `e.mem` and close SSTable readers an in-flight iterator still holds. **M4 is the first milestone where the engine gets genuinely concurrent access**, so every remaining M4 item increases exposure — building them first means reworking them all after | High | **0** | `go test -race` exits **1**, **6** `DATA RACE`. `lsm.go:178-184` binds the live memtable then releases `RLock`; racing writers at `lsm.go:106,163`. Trace: `memtable.go:129` ← `lsm.go:115` ← `raft/storage.go:181` ← `replica.go:177`. Flush swap at `lsm.go:228` |
| D0b | **Raft safety — heartbeat advances commit with no log-match check** | **Highest.** A follower applies entries the leader is about to overwrite → **state-machine divergence**, the exact failure consensus exists to prevent | **Low** | **0** | `raft.go:115-119` sends `Commit: rn.log.committed` to every peer with no `matchIndex` clamp; `raft.go:365` does `commitTo(min64(m.Commit, lastIndex()))` with no log-match check. etcd/raft sends `min(pr.Match, committed)` |

## Tier 1 — Fix before building more M4

| # | Debt | Impact | Effort | Score | Evidence |
|---|------|--------|--------|-------|----------|
| D1 | **No PreVote — rejoining node disrupts a healthy leader** | **High.** Not just churn: it is the leading explanation for the flaky headline test, so it currently corrupts the *evidence* the project runs on. Decisively, two of the six M4 verification bullets (`SCOPE.md:311-312`) are exactly this scenario — without PreVote they are non-deterministic and **cannot function as acceptance evidence at all** | Med | **1** | Zero `PreVote`/`CheckQuorum` matches. Term inflates at `raft.go:195`; leader steps down at `raft.go:247-251`; `nextIndex` nilled at `raft.go:184-185`, reset at `raft.go:212` |
| D1b | **`Replica` does not own its engine** | **High.** `CreateSnapshot` reads `r.rn`/`r.storage`/engine from the caller's goroutine while `run()` mutates them. The comment at `replica.go:262-267` asserting it runs on the Ready loop is **false** — there is no such caller | Med | **1** | `-race` trace: `RawNode.Applied()` `raft.go:416` vs `RaftLog.appliedTo` `log.go:249` ← `Advance` ← `replica.go:213` |
| D1c | **Apply errors swallowed → silent replica divergence** | **High, silent.** `applyEntry` logs and drops errors (`replica.go:296-302`) while `Advance` (`raft.go:491`) advances `applied` regardless | Low | **1** | as cited |
| D2 | **Raft persistence failures are logged and ignored** | **High, silent.** A failed `SaveHardState` or `AppendEntries` does not stop the iteration — the replica goes on to send messages and apply entries, acknowledging state it never persisted. This is a durability violation that produces no error to any caller | **Low** | **1** | `replica.go:155-157` and `replica.go:177-179` — both `log.Printf` then fall through |
| D3 | **Snapshots have no production trigger** | **High.** `CreateSnapshot` has no non-test caller, so in a real run the Raft log grows without bound and is never truncated. The whole snapshot feature is dead code outside tests | **Low** | **1** | `replica.go:268`; only callers are `snapshot_test.go:224`, `snapshot_e2e_test.go:175` |
| D4 | **`Batch` gRPC endpoint bypasses Raft entirely** | **High.** Any client using the KV API writes unreplicated data to one node. M4.8 claims the Raft path "replaces the direct-MVCC write path"; for this endpoint it never did | Med | **2** | `node.go:340-342` calls `s.batch.Batch(...)` with no leader check and no `Propose` |
| D5 | **Three green tests assert the pre-Raft behaviour** | **High, and actively misleading.** These pass today and are evidence *against* replication. Any "the suite is green" claim about M4 is partly resting on tests that require writes *not* to replicate | Low | **2** | `server_test.go:156`, `server_test.go:193`, `integration_test.go:78` |
| D6 | **The gRPC Raft transport has zero test coverage** | **High.** Every Raft test uses an in-process fake transport, and no server-level test starts a Raft-enabled node at all (`startRaftReplica()` never fires because all server tests run peerless). The M3↔M4 seam has never executed in a test | Med | **2** | No test references `RaftService`/`sendRaftMessages`; `node.go:164,230,185`; fakes at `replica_test.go:18`, `snapshot_e2e_test.go:22` |
| D7 | **Proposal↔index matching is positional and leaks** | Med-High. Proposals are bound to log indices by FIFO position over `rd.Entries`, and nothing clears `pendingProps`/`pending` on loss of leadership — a stale proposal can be bound to an unrelated entry's index, and the map leaks | Med | **3** | `replica.go:181-189`; no counterpart to `becomeFollower` on the replica side |
| D8 | **A leader with no snapshot silently strands a follower** | Med-High. `sendAppend` returns and does nothing, surfacing no error. Unreachable today only because nothing compacts — becomes live the moment D3 is fixed, which is why they must land together | **Low** | **3** | `raft.go:144-148` |

---

## Tier 2 — Real debt, safe to carry

| # | Debt | Impact | Effort | Score | Evidence |
|---|------|--------|--------|-------|----------|
| D8b | **Snapshots have a silent 4 MiB ceiling** | Med-High. No `MaxRecvMsgSize`/`MaxCallRecvMsgSize` set, so gRPC's 4 MiB default applies to a payload that is the whole engine serialized in memory. Past 4 MiB `MsgSnap` fails and the error is **discarded**, stalling the follower permanently and silently. Listed here only because nothing triggers snapshots yet — it becomes Tier 1 the moment D3 lands | Low | 3 | `rpc/server.go:21`, `rpc/context.go:18`, `snapshot.go:37`, discard at `node.go:253` |
| D8c | **~10s startup window writes unreplicated data** | Med. `startRaftReplica` waits up to 10s for peer IDs; until then `getReplica()` is nil and `ExecSQL` falls through to direct engine writes that Raft later overwrites | Low | 3 | `node.go:186-206`, fallback at `node.go:374`; single-node has no Raft at all (`node.go:180`) |
| D9 | **Unbounded goroutine per outbound Raft message** | Med. One `go func()` per message, no ordering guarantee, no backpressure, and send errors are **discarded** (`_, _ = client.Step(...)`). Raft tolerates reordering, so this is mainly a resource/observability problem — except that it is also what hides D8b | Low | 4 | `node.go:230-243`, `node.go:253` |
| D9b | **`raft_test.go` harness cannot catch persistence bugs** | Med. `testNetwork.deliverReady` persists `rd.Entries` but **never persists `rd.HardState`**, so no test in `internal/raft` can catch a persistence-ordering or term-durability bug. A whole defect class is structurally invisible to the suite | Low | 4 | `raft_test.go:29` |
| D10 | **`stepc` silently drops inbound messages when full** | Med. A full channel drops a Raft message with only a log line. Correct-by-protocol (Raft retries) but hides overload | Low | 4 | `replica.go:117-121` |
| D13 | **`MsgHeartbeat` does not revert a candidate/pre-candidate to follower** | Med, latent. A candidate or pre-candidate that receives a valid heartbeat (term ≥ its own) records the leader's `leadID` but stays in its (pre)candidate state — only `MsgApp` and `MsgSnap` call `becomeFollower`. **Harmless today:** the node still recognises the leader, resets its election timer, and cannot disrupt (with S4 its next campaign is lease-rejected), so it rejoins in practice. **May matter for S7:** it leaves a node reporting `leadID = L` while `state = StatePreCandidate` — an inconsistent pair that S7's leader-only-reads gating could read. Found while implementing S4 (PreVote); deliberately not fixed there to keep S4 minimal. | Low | 4 | `raft.go:556-559` sets `leadID` without `becomeFollower`; contrast `raft.go:512` (MsgApp) and `raft.go:583` (MsgSnap) |
| D11 | **Tests ignore `MkdirTemp` errors** | Low. `dir, _ := os.MkdirTemp(...)` — on failure `dir` is `""` and the test silently operates on a bogus path. (Checked: cannot delete anything, since `os.RemoveAll("")` is a no-op) | Trivial | 5 | `replica_test.go:32`, `snapshot_e2e_test.go:129` |
| D12 | **`RaftMessage.range_id` is a dead field** | Low. Defined in the wire format, read by no Go code. Harmless but implies a multi-range capability that does not exist | Trivial | 5 | `internal/proto/raft.proto`; zero non-generated references |

---

## Deliberate divergences — decided, not outstanding

These are places where DucklingDB knowingly does something different from the system it is modelled on. They are recorded here so nobody later "fixes" them believing they are oversights. Each states the trade-off, so the decision can be revisited on purpose rather than by accident.

### Apply failure is counted and logged, not fatal

`applyEntry` splits two cases: a deterministic per-request failure becomes a `RequestError` returned to the proposer and is *not* counted; an apply-machinery failure (a malformed entry, an engine error) increments `ApplyErrorCount()` and logs `APPLY FAILED (state machine may have diverged)`. In both cases **the node keeps running.**

> **Prior art** *(from a Supervisor lookup via deepwiki against `cockroachdb/cockroach`; deepwiki is no longer reachable from this session, so the Lead has not verified this independently — treat it as a design lead, not a citation.)* CockroachDB reportedly treats a failure to apply an already-committed command as **fatal**, terminating the node (`maybeFatalOnRaftReadyErr` → `log.KvExec.Fatalf`). The reasoning is that a replica which cannot apply a committed entry has silently diverged from its peers, and silent divergence is worse than a crash: a crashed node is visibly out of the quorum and can be repaired, whereas a diverged one keeps serving wrong answers.

**Why DucklingDB diverges.** This is a learning project whose primary use is being read and stepped through. A node that kills itself mid-investigation destroys the state the reader was trying to inspect, and turns every experiment with a malformed entry into a lost session. Counting and logging keeps the failure observable — `ApplyErrorCount()` is assertable from tests — while leaving the process alive to inspect.

**What this costs, stated plainly.** A replica that hits an apply-machinery failure *is* potentially diverged, and DucklingDB will keep serving reads from it. There is currently nothing that removes such a replica from service, and `ApplyErrorCount()` has no production reader — only tests consult it. So the divergence is detectable but not acted upon.

**When to revisit.** If DucklingDB ever grows a real availability story (S8's failover suite, or up-replication), the right move is probably not "crash like CockroachDB" but "stop serving reads from a replica whose `ApplyErrorCount()` is non-zero, and let Raft re-replicate". That preserves the debuggability this project wants while closing the correctness hole. Until then this stays as-is, on purpose.

### D14 — Snapshot-to-send and log-truncation-floor are one concept; the "hold truncation until delivered" guarantee is not implemented

> **Closed 2026-12-30** by removing the stored snapshot. The leader generates one from its engine whenever a follower needs it, and keeps the entries that follow it until it has arrived. Otherwise the log is cut by size. `Term` at the cut is kept with it. The rest of this section describes what was there before.

DucklingDB uses a single persisted snapshot both as the payload it ships a lagging follower (MsgSnap) and as the floor of its own log: `LSMLogStorage.FirstIndex()` is defined as `snapshotIndex + 1` (`storage.go:76-88`), and `memStorage` assumes the same (its compaction sentinel carries `snap.Metadata.Term`, `log_test.go:85`). So creating a snapshot at index N **is** truncating the log to N — the two cannot move independently.

**What is NOT implemented.** S6's `TestTruncationBlockedUntilSnapshotDelivered` (roadmap S6) asks the leader to hold log truncation (keep `FirstIndex` low) while a snapshot to a lagging follower is undelivered, so the follower keeps a MsgApp fallback. That guarantee is absent; the test is a **visible `t.Skip`** (`snapshot_policy_test.go`) pointing here. It cannot be added without decoupling the two concepts: `SaveSnapshot(applied)` advances `FirstIndex` regardless of what `Compact` is called with, so capping `Compact` at a lagging follower's match — which `RawNode.CompactableIndex` already computes — has no effect on `FirstIndex`. `CompactableIndex` is currently wired to the *physical* `Compact` only (conservative deletion), which is harmless but does not enforce the constraint.

**This is a deliberate divergence from CockroachDB, and the hazard it targets is closed by a different mechanism.** *(CockroachDB behaviour below is from an earlier Supervisor deepwiki lookup; deepwiki is unreachable this session — a design lead, not a verified citation.)* CockroachDB keeps the two concepts separate: the snapshot streamed to a follower is generated on demand, and `addSnapshotLogTruncationConstraint` pins the applied index to block log GC until that snapshot is delivered. DucklingDB **knowingly merges** snapshot-to-send and truncation-floor, appropriate to M4's fixed-membership, single-range scope. The real failure mode the constraint exists to prevent — *snapshot ship fails → follower has neither snapshot nor log → stuck forever* — is closed here without the hold: (a) 64 MiB gRPC ceiling (`rpc/server.go`, `context.go`) so snapshots do not silently fail on size; (b) `Step`/MsgSnap send failures are logged loudly, not discarded (`node.go`); (c) the leader **retries** — `matchIndex` advances only on the follower's ack, so `sendAppend` re-ships every cycle until it lands (`TestFailedSnapshotLeavesFollowerRecoverable`). A follower is never permanently stranded.

**What this costs, stated plainly.** Because `FirstIndex` tracks the snapshot, a follower only *slightly* behind the latest snapshot index is served a full snapshot rather than the few log entries it needs — MsgSnap where MsgApp would do. Wasteful, not incorrect. And there is no MsgApp fallback while a snapshot is in flight: recovery relies entirely on MsgSnap retry succeeding (which it does, per the retry mechanism above).

**Design to implement the hold later — and the trap in it.** Decouple the two concepts: persist a separate `compactedIndex` marker and define `FirstIndex = compactedIndex + 1`, so `SaveSnapshot` no longer moves `FirstIndex`; the leader can then keep a high snapshot (for MsgSnap catch-up) while truncating only to the slowest follower's match.

> **The expensive part — do not skip it.** Both `LSMLogStorage` **and** `memStorage` assume `snapshot.Index == compactionIndex`. If you truncate to `minMatch` while the snapshot sits at `applied`, **`Term(compactedIndex)` is lost**: the leader sends the min-match follower a `MsgApp` whose `prevLogTerm = Term(minMatch)`, but entry `minMatch` has been compacted and the snapshot (at `applied`) does not record its term — so `LogTerm = 0`, the follower rejects, and replication **loops**. Discovered while scoping this (S6). The fix is to keep the boundary term available: either retain the boundary entry (`Compact` deletes `< compactIndex`, keeps `== compactIndex`), or truncate only to `minMatch - 1` so every follower's `prevIndex` stays strictly above the compacted floor. Verify on **both** storage implementations and against crash-recovery (restart → re-apply → the `Term`/`ErrCompacted` boundary). This finding is why one shallow pass looks like an afternoon's work and then loops; land it as its own reviewed lease, not folded into other work.

---

## Tier 3 — Known limitations that should **not** be fixed yet

Both are already documented in the M2 capstone blog. Both are real. Fixing either one now produces work that a later milestone throws away — that is the argument for leaving them, not that they are unimportant.

### `mvccMu` — one global mutex serialises every MVCC read-modify-write

```go
// internal/storage/mvcc/mvcc.go:21
var mvccMu sync.Mutex
```

Held by `MVCCPut`, `MVCCDelete` (`mvcc.go:277,353`) and intent resolution (`intent.go:34,208`). It is **process-wide**: two writes to unrelated keys on unrelated ranges serialise against each other.

**Why not now.** It is a throughput limitation, not a correctness one — and the code comment (`mvcc.go:17-20`) already names the right fix. The proper fix is `M5.6`'s **latch manager**, which serialises per key-span rather than globally, and `M5.7`'s lock table. Hand-rolling striped locks in M4 means building a concurrency-control layer that M5 replaces wholesale. Carry it; delete it in M5.6.

*Caveat worth knowing*: once Step 4 routes all writes through Raft, applies happen on a single Ready-loop goroutine anyway, so `mvccMu` contention on the write path largely disappears on its own. The lock becomes a *read*-path and intent-resolution concern, which is exactly M5's territory.

### Priority `+1` bumping does not converge

```go
// internal/kv/txn/conflict.go:77 and :208
SuggestedMinPri: blocker.Priority + 1,
// internal/kv/txn/runner.go:53
//  3. On retry: bump priority to max(SuggestedMinPri, oldPriority + 1),
```

Two transactions can chase each other upward one priority at a time, so contention is resolved slowly and, under sustained conflict, can livelock rather than converge.

**Why not now.** This is M2 transaction-layer behaviour and is untouched by anything in M4. The real fix is a different arbitration scheme (CockroachDB's approach is to inherit the pusher's priority rather than increment), and it should be designed alongside M5's lock table and wait queues, where the queueing semantics actually live. Changing it in isolation now means re-deciding it in M5.

---

## Findings from the S7 / D-08 diagnosis

### D15 — Does CheckQuorum step the leader down too readily under I/O stall?

**Symptom.** In a full-suite run, `TestFailedSnapshotLeavesFollowerRecoverable` failed with `propose failed: not the leader` (`snapshot_policy_test.go`, then at line 195): the leader the test had captured stepped down mid-test, so a propose to it was refused.

**Ruled out.** CPU starvation is *not* the trigger — a load ladder of 0/2/5/10 background CPU hogs left the test **60/60**, and CPU+disk load left it **15/15**. S7 is not the cause — the kvserver+raft code the test exercises is behaviourally identical between S6 (`b026839`) and S7 HEAD; the only change is renaming `errors.New("not the leader")` to the `ErrNotLeader` sentinel (same string, same condition).

**Not pinned, and — stated plainly — NOT reproduced outside the full suite.** The flake was observed only under `go test ./...` (all packages in parallel); no controlled environment (isolated `-count`, CPU ladder, CPU+disk) reproduced it. So the mechanism below is a hypothesis, not a confirmed cause.

**Open question.** Under I/O or scheduler stall, the leader's Ready-loop can block on persistence (`SaveHardState`/`AppendEntries` → engine → disk). If it cannot process `MsgHeartbeatResp` in time, `recentActive` goes stale and CheckQuorum (S4) steps it down — even though the cluster is healthy, just slow. The S4 timing margins (tick 10 ms, election 100–200 ms, heartbeat 30 ms) **assume no I/O stall**. This is most fragile with one follower partitioned: quorum is then leader + one follower, so that single follower stalling is enough to trip the leader's self-step-down.

**Why it matters.** Production on a loaded host or slow disk hits exactly this condition, and there is no "reduce the load" lever there. If CheckQuorum is over-eager under stall, real leaders will churn under real load.

**Current mitigation (not a fix for this).** The test now proposes to whichever node currently leads and retries on a leadership change (a real client does the same), and it counts+logs each change so churn is never hidden. That removes the *test* fragility; it does not answer whether the *product* churns too easily.

### D16 — "Run N times isolated" gates are blind to cross-package contention flakes

Every acceptance gate in `M4_CONSENSUS_ROADMAP.md` runs one test in isolation (`-run X -count=N`). D15 proves that shape is structurally blind to a flake that only appears under full-suite contention: `TestFailedSnapshotLeavesFollowerRecoverable` is **20/20 isolated** (even under CPU saturation) yet failed in `go test ./...`. An isolated `-count=20` gate — exactly what the S6 roadmap specified for it — would have passed and given false confidence.

**Proposal.** For any step touching Raft or timing (S4–S8), add at least one gate that runs the **full suite repeatedly** (e.g. `go test ./... -count=3`), not only isolated per-test counts. Isolated counts catch per-test nondeterminism; only full-suite repetition catches contention-coupled flakes.

---

## Suggested order

**D0a → D1b → D0b+D1c+D2 → D1 → D4+D5+D7 → D3+D8+D8b → D6+D9b**, matching `M4_CONSENSUS_ROADMAP.md` S1–S8.

Rationale for the two non-obvious placements:

- **D0a (the race) goes first, ahead of PreVote**, even though PreVote is what makes the suite readable. Corruption outranks determinism, and S1–S3 have self-contained acceptance (`-race` clean, deterministic unit tests) that does not depend on the flaky e2e path — so determinism is not actually needed until S5's tests start involving real elections. Putting PreVote first would leave a data-corruption risk sitting under three more steps.
- **D3 and D8 must ship together.** The silent-strand branch (`raft.go:144-148`) is unreachable today *only* because nothing compacts. Adding a snapshot trigger without fixing the strand converts a dead branch into a live, silent liveness bug.

D2, D5, D8, D1c are all Low effort and ride along with the step that touches the same code — do not schedule them as separate work.

Tier 2 is genuinely optional before M4 closes. Tier 3 stays until M5.
