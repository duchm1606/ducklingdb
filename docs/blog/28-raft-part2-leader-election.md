# Raft, Part 2 — Leader Election: From Ticking to Voting to Leading

Leader election in Raft is deceptively simple on paper — a node waits, then asks for votes, then maybe becomes leader — but the implementation details matter in ways that the paper summary glosses over. This post traces the full path from the first `Tick()` call to `becomeLeader` appending its no-op entry.

---

## Why a clock-free state machine needs ticking

`RawNode` has no goroutines and no timers. It is a pure state machine: call `Tick()`, call `Step(msg)`, collect pending work via `Ready()`. Nothing happens on its own. This is intentional — a state machine with internal goroutines is hard to test deterministically, because you can't control when internal goroutines fire relative to your test assertions.

The external driver (`Replica.run()` in the kvserver) owns the real timer:

```go
r.ticker = time.NewTicker(tickInterval)
go r.run()
```

Every tick of that 10ms timer results in a `rn.Tick()` call. The `Tick()` method advances either `electionElapsed` (followers and candidates) or `heartbeatElapsed` (leaders):

```go
func (rn *RawNode) Tick() {
    switch rn.state {
    case StateFollower, StateCandidate:
        rn.electionElapsed++
        if rn.electionElapsed >= rn.electionTimeout {
            rn.electionElapsed = 0
            rn.Step(Message{Type: MsgHup, From: rn.id, To: rn.id})
        }
    case StateLeader:
        rn.heartbeatElapsed++
        if rn.heartbeatElapsed >= heartbeatTimeout {
            rn.heartbeatElapsed = 0
            rn.Step(Message{Type: MsgBeat, From: rn.id, To: rn.id})
        }
    }
}
```

`MsgHup` and `MsgBeat` are internal messages — they never go on the wire. They are just a way to trigger behavior inside `Step()` using the same dispatch path as network messages, keeping `Tick()` itself trivially simple.

`electionTimeout` is randomized at construction and re-randomized on every state transition, as described in Part 1. A follower that receives a `MsgApp` or `MsgHeartbeat` from the current leader resets `electionElapsed = 0`, so the timeout keeps getting pushed forward as long as the leader is alive.

---

## What `becomeCandidate` does

When `electionElapsed >= electionTimeout`, `MsgHup` fires, and `Step` calls `becomeCandidate`:

```go
func (rn *RawNode) becomeCandidate() {
    rn.state = StateCandidate
    rn.term++
    rn.votedFor = rn.id
    rn.leadID = none
    rn.votes = map[uint64]bool{rn.id: true}
    rn.electionElapsed = 0
    rn.electionTimeout = electionTimeoutMin + rand.Intn(electionTimeoutMax-electionTimeoutMin)
}
```

Four things happen atomically in this function:

1. **`term++`** — every election attempt increments the term. Terms are Raft's logical clock. A node that receives a message with a higher term immediately steps down, so term increments are what break ties and prevent stale leaders from causing harm.

2. **`votedFor = rn.id`** — the candidate votes for itself. This counts toward quorum. A node only votes for one candidate per term, so self-voting uses up the vote slot.

3. **`leadID = none`** — the current leader (if there was one) is cleared. An election is in progress.

4. **`votes = {rn.id: true}`** — the votes map is initialized with the self-vote. Subsequent `MsgVoteResp` entries will fill in the rest.

After `becomeCandidate`, `Step` calls `bcastRequestVote()`:

```go
func (rn *RawNode) bcastRequestVote() {
    for _, id := range rn.peers {
        if id == rn.id {
            continue
        }
        rn.send(Message{
            Type:    MsgVote,
            To:      id,
            Term:    rn.term,
            Index:   rn.log.lastIndex(),
            LogTerm: rn.log.lastTerm(),
        })
    }
}
```

The `MsgVote` carries the candidate's last log index and last log term. These are the "log completeness" credentials — a voter checks them before granting a vote.

---

## The two-part vote grant condition

A follower receiving `MsgVote` applies two independent checks before granting:

```go
case MsgVote:
    canGrant := rn.votedFor == none || rn.votedFor == m.From
    logOK := rn.log.isUpToDate(m.Index, m.LogTerm)
    if m.Term >= rn.term && canGrant && logOK {
        rn.votedFor = m.From
        rn.leadID = m.From
        rn.electionElapsed = 0
        rn.send(Message{Type: MsgVoteResp, To: m.From, Term: rn.term})
    } else {
        rn.send(Message{Type: MsgVoteResp, To: m.From, Term: rn.term, Reject: true})
    }
```

**Check 1 — term and prior vote**: `m.Term >= rn.term && (votedFor == none || votedFor == m.From)`. This node must not have already voted for someone else this term. The `m.Term >= rn.term` guard is redundant here because the outer term-check at the top of `Step` already steps this node down to `m.Term` if it was lower, but it makes the condition self-contained.

**Check 2 — log up-to-date**: `rn.log.isUpToDate(m.Index, m.LogTerm)`. The candidate's log must be at least as complete as ours:

```go
func (l *RaftLog) isUpToDate(lastIndex, lastTerm uint64) bool {
    myTerm := l.lastTerm()
    myIndex := l.lastIndex()
    if lastTerm != myTerm {
        return lastTerm > myTerm
    }
    return lastIndex >= myIndex
}
```

Higher term wins outright. If terms are equal, higher index wins. This rule ensures that a node that received more entries (under a previous leader) cannot be displaced by a candidate whose log is shorter. It is the mechanism that enforces Raft §5.4's "leader completeness" guarantee: a leader elected by a quorum must have at least as much log as any node in that quorum, because each voter checks that the candidate is up-to-date before voting.

---

## Counting votes and becoming leader

When a `MsgVoteResp` arrives at the candidate:

```go
case MsgVoteResp:
    if rn.state != StateCandidate {
        return nil
    }
    rn.votes[m.From] = !m.Reject
    granted := 0
    for _, v := range rn.votes {
        if v {
            granted++
        }
    }
    if granted >= rn.quorum() {
        rn.becomeLeader()
    }
```

`quorum()` is `len(rn.peers)/2 + 1`. For a 3-node cluster, that is 2. The candidate itself voted in `becomeCandidate`, so one `MsgVoteResp{Reject: false}` from any peer is enough to reach quorum.

The votes map is not bounded — if more responses come in after quorum is already reached, they are recorded but the quorum check will re-fire and call `becomeLeader` again. That's a bug worth noting. In practice it doesn't happen because `becomeLeader` immediately transitions `state` to `StateLeader`, and the `if rn.state != StateCandidate` guard at the top of the `MsgVoteResp` case stops processing any further responses.

---

## What `becomeLeader` does

```go
func (rn *RawNode) becomeLeader() {
    rn.state = StateLeader
    rn.leadID = rn.id
    rn.heartbeatElapsed = 0

    lastIdx := rn.log.lastIndex()
    rn.nextIndex = make(map[uint64]uint64, len(rn.peers))
    rn.matchIndex = make(map[uint64]uint64, len(rn.peers))
    for _, id := range rn.peers {
        rn.nextIndex[id] = lastIdx + 1
        rn.matchIndex[id] = 0
    }
    rn.matchIndex[rn.id] = lastIdx

    // Append no-op entry to commit previous-term entries.
    rn.log.append(Entry{Term: rn.term, Index: lastIdx + 1})
    rn.matchIndex[rn.id] = lastIdx + 1
    rn.maybeAdvanceCommit()
    rn.bcastAppend()
}
```

Three things are set up here that the rest of the replication protocol depends on:

**`nextIndex[peer]`** starts at `lastIdx + 1` for all peers — the leader's optimistic guess that every follower is fully caught up. If a follower is actually behind, the first `MsgApp` will be rejected, and the leader backs off `nextIndex` until it finds the right starting point. Part 3 covers this in detail.

**`matchIndex[peer]`** starts at 0 — the leader's confirmed knowledge of how far each peer has replicated. Zero means "we know nothing yet." Only `MsgAppResp` successes advance `matchIndex`, and only a quorum of `matchIndex` values being high enough triggers a commit advancement.

**`matchIndex[rn.id]`** is set to `lastIdx` (the index before the no-op), then immediately updated to `lastIdx + 1` after appending the no-op. The leader's own log is always "confirmed" — it doesn't need to send itself a `MsgApp`.

---

## The no-op entry and why it matters

The new leader's first act is appending `Entry{Term: rn.term, Index: lastIdx + 1}` with `Data: nil` — a no-op. This is Raft §5.4.2.

Consider a scenario: a previous leader replicated entry 5 to two out of three nodes, then crashed before committing. The new leader starts with entry 5 in its log (it won the election because its log was up-to-date), but entry 5 has `Term = previousTerm`. The new leader cannot safely declare entry 5 committed, because it doesn't know whether the third node (now reachable again) might have a conflicting entry 5 from an even earlier term.

The no-op forces this. The new leader appends entry 6 with `Term = newTerm`. It broadcasts this to followers. When followers accept entry 6 and respond, `matchIndex` advances to 6 on a quorum. `maybeAdvanceCommit()` then commits everything up to 6 — including entry 5. The old entry rides to safety on the coattails of the new one.

Without the no-op, a new leader would sit idle and never commit entries from prior terms. Any entry already in the log would be stranded, invisible to clients, even though it was actually replicated to a majority.

---

## Single-node fast path

```go
case MsgHup:
    rn.becomeCandidate()
    if len(rn.peers) == 1 {
        rn.becomeLeader()
        return nil
    }
    rn.bcastRequestVote()
```

A single-node cluster skips the vote entirely and immediately calls `becomeLeader`. There are no peers to ask for votes, and quorum is 1 (itself). This matters for unit tests and for the initial bootstrap of a single-node development instance.

---

## Design choices & alternatives

### Why re-randomize `electionTimeout` on `becomeFollower` as well as `becomeCandidate`?

If a candidate fails to win an election (no quorum reached, term conflict), it calls `becomeFollower`. Re-randomizing at that point means the next election attempt starts with a fresh timeout rather than whatever remained from the last attempt. Without re-randomization, two candidates that failed together would time out together again on the next attempt.

### Why is `leadID` set optimistically in `Step(MsgVote)`?

When this node votes for a candidate, it sets `rn.leadID = m.From`. The candidate hasn't been confirmed as leader yet — it just got this one vote. But from this node's perspective, the most likely outcome is that `m.From` wins. Setting `leadID` early means `Replica.Lead()` returns a useful answer slightly earlier for external callers. If the election fails and a different node wins, the next `MsgApp` or `MsgHeartbeat` from the actual leader will call `becomeFollower(term, m.From)` and update `leadID` correctly.

### Why not pre-vote (Raft extension)?

The pre-vote optimization adds a preliminary round where a candidate checks whether it would win an election before actually incrementing its term. This avoids disrupting a healthy cluster when a partitioned node rejoins and immediately calls `becomeCandidate`, bumping its term and forcing everyone else to step down. For DucklingDB's educational scope, the disruption is acceptable and the extra round trip is not worth the complexity.

### Why `granted >= rn.quorum()` not `granted > len(rn.peers)/2`?

They're the same for odd cluster sizes. For even cluster sizes (not recommended for Raft), `quorum()` is `N/2 + 1`, which requires a strict majority. Using `> N/2` would require only `N/2` votes in an even cluster, allowing two candidates to each claim majority simultaneously. The `+1` in `quorum()` makes this impossible.

---

## What's next

With a leader elected and `nextIndex`/`matchIndex` initialized, the cluster is ready to replicate log entries. The next post covers `sendAppend`, the follower's consistency check, rejection backtracking, log truncation, and the quorum math inside `maybeAdvanceCommit` that determines when a client finally gets a success response.
