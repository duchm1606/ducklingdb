# Raft, Part 3 — Log Replication: AppendEntries, Commit Advancement, and Log Truncation

After a leader is elected, its job is to replicate every write to a quorum of followers before telling the client the write succeeded. This post traces the full replication path — from `sendAppend` constructing a `MsgApp`, through the follower's consistency check, through rejection and backtracking, all the way to `maybeAdvanceCommit` deciding when it's safe to advance the commit index.

---

## Why the leader sends previous index and term

When the leader sends entries to a follower, it doesn't just send the new entries. It also sends the index and term of the entry immediately preceding them:

```go
func (rn *RawNode) sendAppend(to uint64) {
    next := rn.nextIndex[to]
    prevIndex := next - 1
    prevTerm, err := rn.log.term(prevIndex)
    if err != nil {
        prevTerm = 0
    }
    entries := rn.log.entries(next, rn.log.lastIndex()+1)
    rn.send(Message{
        Type:    MsgApp,
        To:      to,
        Term:    rn.term,
        Index:   prevIndex,
        LogTerm: prevTerm,
        Entries: entries,
        Commit:  rn.log.committed,
    })
}
```

`Index` and `LogTerm` in the message are `prevIndex` and `prevTerm` — the consistency anchor. The follower checks that its own log contains an entry at `prevIndex` with term `prevTerm`. If that check passes, the follower knows its log is consistent with the leader's log up through `prevIndex`, so appending the new entries starting at `prevIndex + 1` is safe.

If the check fails, the follower rejects the message. This is the detection mechanism for log divergence: the follower's log might have entries from a prior term that conflict with the leader's entries at the same indices.

---

## The follower's consistency check

```go
case MsgApp:
    if m.Term < rn.term {
        rn.send(Message{Type: MsgAppResp, To: m.From, Term: rn.term,
            Reject: true, RejectHint: rn.log.lastIndex()})
        return nil
    }
    rn.becomeFollower(m.Term, m.From)
    if m.Index > 0 {
        t, err := rn.log.term(m.Index)
        if err != nil || t != m.LogTerm {
            rn.send(Message{Type: MsgAppResp, To: m.From, Term: rn.term,
                Reject: true, RejectHint: rn.log.lastIndex()})
            return nil
        }
    }
    if len(m.Entries) > 0 {
        rn.log.append(m.Entries...)
    }
    if m.Commit > rn.log.committed {
        rn.log.commitTo(min64(m.Commit, rn.log.lastIndex()))
    }
    rn.send(Message{Type: MsgAppResp, To: m.From, Term: rn.term,
        Index: rn.log.lastIndex()})
```

Four steps:

1. **Stale term rejection**: if `m.Term < rn.term`, this message is from an old leader. Reject it and include our own term so the sender steps down.

2. **Authority establishment**: `becomeFollower(m.Term, m.From)` — a valid `MsgApp` from a same-or-higher-term leader resets `electionElapsed` and records `m.From` as the leader. This also handles the case where a candidate receives a `MsgApp` from a node with equal term: the candidate must step down (§5.2).

3. **Consistency check**: `rn.log.term(m.Index)` looks up what term entry `m.Index` has. If it doesn't match `m.LogTerm`, the log diverges at or before this point. Reject with `RejectHint = rn.log.lastIndex()`.

4. **Append and commit**: if the check passes, append the entries (which may truncate conflicting unstable entries — see below), then advance `committed` to `min(m.Commit, rn.log.lastIndex())`. The min guard prevents the follower from committing beyond what it actually has.

The response carries `Index: rn.log.lastIndex()` — not just an ack, but the follower's new last index after the append. The leader uses this to update `matchIndex[from]` directly.

---

## Log truncation in `append`

When a follower receives entries that conflict with its own unstable entries, the conflicting entries must be discarded. This is how Raft handles a follower that received entries from a deposed leader:

```go
func (l *RaftLog) append(entries ...Entry) uint64 {
    if len(entries) == 0 {
        return l.lastIndex()
    }
    first := entries[0].Index
    if len(l.unstable) > 0 && first <= l.unstable[len(l.unstable)-1].Index {
        cutAt := int(first - l.unstable[0].Index)
        if cutAt < 0 {
            cutAt = 0
        }
        if cutAt <= len(l.unstable) {
            l.unstable = l.unstable[:cutAt]
        }
    }
    l.unstable = append(l.unstable, entries...)
    return l.lastIndex()
}
```

The `cutAt` calculation: if incoming entries start at index `first`, and the existing unstable entries start at `l.unstable[0].Index`, then everything in `l.unstable` at position `cutAt` and beyond has index `>= first` and must be replaced. The slice operation `l.unstable = l.unstable[:cutAt]` drops the conflicting tail, then the new entries are appended in place.

Only unstable entries can be truncated this way. Stable entries (already persisted to storage) are never truncated in this implementation. That's correct because a follower only receives entries that the leader has committed to its own log, and committed entries are never rolled back.

---

## Rejection backtracking

When a follower rejects a `MsgApp`, the leader receives a `MsgAppResp` with `Reject: true`:

```go
case MsgAppResp:
    if rn.state != StateLeader {
        return nil
    }
    if m.Reject {
        if m.RejectHint < rn.nextIndex[m.From] {
            rn.nextIndex[m.From] = m.RejectHint + 1
        } else {
            if rn.nextIndex[m.From] > 1 {
                rn.nextIndex[m.From]--
            }
        }
        rn.sendAppend(m.From)
    } else {
        if m.Index > rn.matchIndex[m.From] {
            rn.matchIndex[m.From] = m.Index
            rn.nextIndex[m.From] = m.Index + 1
        }
        rn.maybeAdvanceCommit()
    }
```

The `RejectHint` in the response is the follower's `lastIndex()` at the time of rejection. The leader sets `nextIndex[from] = RejectHint + 1` — jumping directly to just past the follower's last known entry. This is a fast path: instead of decrementing `nextIndex` by 1 per round trip (which would require many rounds for a severely lagging follower), the leader jumps to a position that has a reasonable chance of succeeding.

The fallback `nextIndex[m.From]--` applies when `RejectHint >= nextIndex[from]` — a strange case that could happen if messages arrive out of order. In that case, the leader backs off one step at a time rather than jumping forward, which would be wrong.

After adjusting `nextIndex`, `sendAppend` fires immediately. There's no waiting for the next tick — we want to catch the follower up as fast as possible.

---

## `maybeAdvanceCommit` and the §5.4.2 current-term rule

Once a successful `MsgAppResp` updates `matchIndex`, the leader checks whether a new index can be committed:

```go
func (rn *RawNode) maybeAdvanceCommit() {
    last := rn.log.lastIndex()
    for n := last; n > rn.log.committed; n-- {
        t, err := rn.log.term(n)
        if err != nil {
            break
        }
        if t != rn.term {
            break
        }
        count := 0
        for _, idx := range rn.matchIndex {
            if idx >= n {
                count++
            }
        }
        if count >= rn.quorum() {
            rn.log.commitTo(n)
            break
        }
    }
}
```

The loop starts at `lastIndex` and works backward. For each candidate index `n`, it checks two things:

**First**: `t != rn.term`. If the entry at index `n` was written by a previous leader, the loop breaks immediately. A leader may only commit entries from the current term. This is §5.4.2's "only commit current-term entries" rule.

Why does this matter? Suppose a leader replicates entry 5 with term 2 to two nodes, then crashes without committing. A new leader (term 3) is elected. It has entry 5 in its log. Can it declare entry 5 committed? No — doing so would be unsafe because a third scenario exists where another node might have overwritten entry 5. Only once the new leader replicates a new entry (with term 3) to a quorum, effectively "endorsing" the prior entries by association, can the old entries be safely committed. The no-op entry from `becomeLeader` triggers exactly this.

**Second**: the quorum count. `matchIndex` includes the leader itself (set to `lastIndex()` when entries were appended), so the leader's own copy counts toward quorum. For a 3-node cluster with quorum 2, one follower confirming an entry is enough to commit it.

The loop breaks as soon as it finds the highest committable index. Because we scan from `last` downward, the first `n` that passes both checks is the highest index committable, and committing it implicitly commits everything below it too.

---

## Heartbeats carry the commit index

A `MsgHeartbeat` is not just a liveness ping. It also carries the leader's `committed`:

```go
func (rn *RawNode) bcastHeartbeat() {
    for _, id := range rn.peers {
        if id == rn.id {
            continue
        }
        rn.send(Message{
            Type:   MsgHeartbeat,
            To:     id,
            Term:   rn.term,
            Commit: rn.log.committed,
        })
    }
}
```

The follower applies it:

```go
case MsgHeartbeat:
    if m.Term >= rn.term {
        rn.electionElapsed = 0
        rn.leadID = m.From
        rn.log.commitTo(min64(m.Commit, rn.log.lastIndex()))
    }
    rn.send(Message{Type: MsgHeartbeatResp, To: m.From, Term: rn.term})
```

This means followers don't need a `MsgApp` to learn about new commits — the periodic heartbeat propagates the commit index even to followers that are fully caught up and not receiving entries.

The heartbeat response also triggers a catch-up check:

```go
case MsgHeartbeatResp:
    if rn.state == StateLeader {
        if rn.matchIndex[m.From] < rn.log.lastIndex() {
            rn.sendAppend(m.From)
        }
    }
```

If a follower's `matchIndex` is behind the leader's `lastIndex`, a heartbeat response is the signal to start replication. A node that was partitioned for a while and just rejoined will trigger this path the moment the leader receives its first heartbeat response.

---

## Design choices & alternatives

### Why scan backward from `lastIndex` in `maybeAdvanceCommit` instead of forward from `committed`?

Scanning backward lets you find the highest committable index in one pass. Scanning forward would require iterating through all committed entries again on each call. The backward scan breaks as soon as it finds the first (highest) index that passes both checks — everything below it is also guaranteed to be committed because the quorum count is monotonically non-decreasing as we move to lower indices.

### Why send `RejectHint = rn.log.lastIndex()` and not a binary search hint?

CockroachDB's full Raft implementation uses a more sophisticated backtrack hint that includes the conflicting term, allowing the leader to skip entire term boundaries in one round trip. DucklingDB sends the follower's last index, which is enough for the simple case: if the follower is far behind, the leader jumps directly to just past the follower's last entry and tries again. A more sophisticated hint would save round trips when there are many term boundaries in the diverged region, but adds implementation complexity that isn't necessary at this scale.

### Why commit only current-term entries (§5.4.2)?

The paper gives a concrete counterexample (Figure 8) where committing prior-term entries directly leads to lost writes. The scenario: leader replicates entry to a minority, loses leadership, another leader rewrites the same index with a different entry, then the first leader is re-elected and tries to commit its original entry as "replicated to a majority." The §5.4.2 rule prevents this by requiring the commitment of at least one current-term entry, which forces a quorum to acknowledge the leader's authority in the current term before any prior-term entries are locked in.

### Why does `matchIndex` include the leader itself?

The leader's local log is always authoritative — there is no need for the leader to send itself a `MsgApp` and wait for itself to respond. Setting `matchIndex[rn.id]` to the last appended index immediately means the leader counts toward quorum as soon as it appends. In a 3-node cluster, this means one peer response is enough to commit, which is the correct minimum.

---

## What's next

The state machine produces log entries, commits them, and produces messages — but it never touches a socket or a file. The next post covers the `Ready` loop that bridges the pure state machine to actual I/O: persisting `HardState` and entries, delivering messages over gRPC, applying committed entries to the MVCC engine, and the specific ordering constraints that make crash recovery safe.
