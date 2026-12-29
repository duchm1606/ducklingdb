# Raft, Part 1 — Why Consensus? The Problem With Two Nodes and No Agreement

Distributed databases break in ways that single-node databases cannot — this post explains the specific failure mode that consensus protocols like Raft exist to prevent, and introduces the guarantees that DucklingDB's M4 implementation provides.

---

## The problem with two nodes

Suppose you have two database nodes, each owning a copy of the data. A client writes `x = 1` to node A. A network partition severs A from B. Another client writes `x = 2` to node B. The partition heals. Now what?

Both nodes accepted a write. Neither knows who was right. You have two conflicting values for the same key and no ground truth to resolve them. This isn't a theoretical edge case — any system that lets two nodes independently accept writes will eventually land here.

The naive fix is to require both nodes to agree before accepting any write. But that just relocates the problem: if A and B both need to agree, what happens when B crashes? Now A can't accept any writes at all, because it can't get confirmation from the unreachable B. You've traded "conflicting writes" for "writes blocked forever."

Consensus protocols navigate between these two failure modes. Raft's specific solution: **exactly one node is the leader at any moment, and only the leader accepts writes**. All other nodes are followers. A write is committed only after a quorum of nodes (more than half) confirms it has been stored. This gives you two properties that co-exist:

1. **No conflicting writes** — only the leader can propose entries, so there's only one source of truth.
2. **Availability under minority failures** — if one node in a 3-node cluster crashes, the remaining two are still a quorum. Writes continue.

---

## What Raft guarantees

The Raft paper (Ongaro & Ousterhout, 2014) frames consensus around three properties:

**Election safety**: at most one leader can be elected in any given term. A node becomes leader only after receiving votes from a majority. Because a node votes for at most one candidate per term, two candidates cannot both reach a majority — the math of overlapping majorities prevents it.

**Log matching**: if two logs contain an entry with the same index and term, the logs are identical in all entries up through that index. This means the Raft log is a total order that all nodes agree on.

**Leader completeness**: once an entry is committed (replicated to a quorum), every future leader will have that entry in its log. Committed entries are never lost, regardless of subsequent failures and elections.

In DucklingDB, this translates to: once a write goes through Raft and the client gets a success response, that write survives any minority node failure, including the leader crashing immediately after responding.

---

## Leader-based writes

The leader model simplifies the implementation significantly. Every write goes through one node, so there is never a question of which write happened "first" — the leader assigns each write a log index, and that ordering is the canonical ordering. Followers replicate the leader's log; they don't contribute entries of their own.

This is different from multi-master replication, where any node can accept writes and conflicts are resolved after the fact. Raft is deliberately not that. The tradeoff is that writes route through one machine (the leaseholder in production systems), which creates a potential bottleneck. For M4, with a single range, the simplification is worth it.

---

## Why randomized election timeouts

Raft elects a new leader by having nodes hold an election when they stop hearing from the current leader. If every node used the same timeout, all followers would start an election simultaneously, split their votes between themselves, fail to reach quorum, and restart — repeatedly. The protocol would livelock.

The fix is randomized timeouts. Each node picks its `electionTimeout` independently from a range:

```go
const (
    electionTimeoutMin = 10
    electionTimeoutMax = 20
    heartbeatTimeout   = 3
)
```

With a tick interval of 10ms, follower timeouts fall between 100ms and 200ms. The node that times out first starts an election and broadcasts `MsgVote` to all peers. By the time the slower nodes time out, the early starter has usually already collected enough votes. Even when two nodes do time out at nearly the same time, a re-randomization on each restart makes a second split unlikely.

`becomeFollower` and `becomeCandidate` both re-randomize the timeout:

```go
func (rn *RawNode) becomeFollower(term, lead uint64) {
    rn.state = StateFollower
    rn.term = term
    rn.leadID = lead
    rn.votedFor = none
    rn.votes = nil
    rn.nextIndex = nil
    rn.matchIndex = nil
    rn.electionElapsed = 0
    rn.electionTimeout = electionTimeoutMin + rand.Intn(electionTimeoutMax-electionTimeoutMin)
}
```

Every state transition that resets the election clock also re-draws the timeout. A node that was unlucky once gets a fresh chance on the next round.

---

## The `none` constant and what `leadID = 0` means

```go
const none uint64 = 0
```

Zero is used throughout the Raft state machine to mean "unknown" or "not set." When a node starts up, `leadID = 0` — it doesn't know who the leader is yet. When a node calls `becomeCandidate()`, it sets `leadID = none` because an election is in progress and no leader exists yet.

The `none` constant appears in three places:

- `votedFor = none` — this node has not voted in the current term
- `leadID = none` — this node does not know the current leader
- `lead = none` argument to `becomeFollower` — when processing a `MsgVote`, the node's leader is not yet established, so the follower stays in the dark about leadership until it receives actual `MsgApp` or `MsgHeartbeat` traffic

Zero as a sentinel works because node IDs start at 1. The `Replica` in `kvserver` checks this before accepting proposals:

```go
func (r *Replica) Propose(ctx context.Context, data []byte) error {
    if r.leadID.Load() != r.id {
        return errors.New("not the leader")
    }
    ...
}
```

If `leadID` is 0, `r.id` is never 0, so the check fails correctly — a node that doesn't know the leader will refuse to serve writes. This is the right behavior: a node that isn't certain it's the leader should not accept client requests. Accepting and then discovering you're a stale leader is the exact split-brain scenario consensus is designed to prevent.

---

## Design choices & alternatives

### Why leader-based instead of multi-Paxos with any-node proposals?

Multi-Paxos allows any node to propose values, with a distinguished "distinguished learner" to detect conflicts. This achieves higher throughput under high concurrency but is significantly harder to implement correctly, particularly around leader changes and log gaps. Raft's restriction that only the leader proposes entries means the log is always a contiguous sequence of entries from one author at a time. The Raft paper explicitly calls out "understandability" as a design goal, and DucklingDB inherits that motivation.

### Why three-node quorum instead of two-node replication?

With two nodes, quorum requires both. Any single failure — including the leader crashing — halts writes. A three-node cluster tolerates one failure while keeping quorum at two. This is the minimum cluster size that gives meaningful fault tolerance. DucklingDB's M4 tests use a three-node setup for exactly this reason.

### Why `electionTimeoutMax = 20` and not higher?

The broader the random window, the less likely two nodes time out simultaneously. But a wider window also means a follower might wait up to 200ms before noticing the leader is gone, adding 200ms of unavailability after a leader crash. The 10–20 tick range (100–200ms at 10ms/tick) is the same default Raft uses in etcd. It's a practical balance between split-vote avoidance and recovery latency.

### Why not a fixed leader hierarchy (node 1 is always preferred)?

Fixed hierarchy means node 1 always becomes leader after a crash. In a homogeneous cluster, that concentrates load on one machine even when it's not the fastest. More importantly, if node 1 is in a slow network partition, the protocol would repeatedly try to elect it, delaying availability. Random timeouts let the cluster self-organize around whoever can actually reach a quorum.

---

## What's next

The next post walks through the full election cycle — from the first `Tick()` call advancing `electionElapsed`, to `becomeCandidate`, to the vote grant check in `Step(MsgVote)`, to `becomeLeader` appending the no-op entry. The why is now clear; the how is the next piece.
