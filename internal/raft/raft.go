package raft

import (
	"errors"
	"math/rand"
	"slices"
)

var (
	// ErrNotLeader is returned by operations only the leader can perform.
	ErrNotLeader = errors.New("not the leader")
	// ErrLeaderNotReady means this node won its election but has not yet
	// committed an entry in its own term, so it cannot tell which earlier
	// entries are committed. The condition clears by itself.
	ErrLeaderNotReady = errors.New("leader has not committed in its term yet")
)

const (
	electionTimeoutMin = 10
	electionTimeoutMax = 20
	heartbeatTimeout   = 3
)

// none is used for "no vote / no leader".
const none uint64 = 0

// RawNode is a pure Raft state machine. No goroutines, no I/O, no timers.
// Drive it by calling Tick() every interval and Step(msg) on incoming messages.
// Collect pending work by calling Ready() after each Tick/Step.
type RawNode struct {
	id    uint64
	state StateType
	term  uint64

	// votedFor is the candidate this node voted for in current term.
	votedFor uint64
	// votes tracks votes received when we are a candidate.
	votes map[uint64]bool

	leadID  uint64
	members Members

	progress     map[uint64]*progress // of the other members; nil unless we lead
	needSnapshot []uint64             // drained by Ready()
	successor    uint64               // whom we are about to hand the leadership to; see TransferLeader
	takeOver     bool                 // the leader wants us to take its place

	// preVote runs an extra pre-election round (probe at term+1 without
	// adopting it) before campaigning for real, so a partitioned node that
	// keeps timing out cannot inflate its term and disrupt a healthy leader on
	// heal (Raft §9.6). checkQuorum lets a leader step down when it can no
	// longer reach a quorum, and lets followers refuse a challenger while they
	// still hear from a leader ("disruptive server" lease). Both default on in
	// NewRawNode; tests toggle them to exercise the counterfactual.
	preVote     bool
	checkQuorum bool

	log *RaftLog

	electionElapsed  int
	heartbeatElapsed int
	electionTimeout  int // randomized [min, max)

	// ReadIndex bookkeeping (leader only, except readSeq).
	readSeq      uint64
	pendingReads []ReadState
	readStates   []ReadState // confirmed; drained by Ready()

	msgs     []Message  // outbound; drained by Ready()
	prevSoft *SoftState // detect state changes for SoftState in Ready
	prevHard HardState  // detect changes for HardState in Ready

	err error // the storage has failed
}

// NewRawNode constructs a RawNode. The members are those that result from the entries
// applied so far.
func NewRawNode(id uint64, members Members, storage *LogStorage) (*RawNode, error) {
	hs, err := storage.InitialState()
	if err != nil {
		return nil, err
	}
	applied, err := storage.LoadApplied()
	if err != nil {
		return nil, err
	}
	rn := &RawNode{
		id:              id,
		state:           StateFollower,
		members:         members,
		preVote:         true,
		checkQuorum:     true,
		log:             newRaftLog(storage),
		electionTimeout: electionTimeoutMin + rand.Intn(electionTimeoutMax-electionTimeoutMin),
	}
	rn.term = hs.Term
	rn.votedFor = hs.VotedFor
	// An entry may be applied without the commit index being on disk. The entries in
	// between were committed but not applied before a crash; nextEntries has them.
	rn.log.commitTo(max(hs.Commit, applied))
	rn.log.appliedTo(applied)
	rn.prevHard = rn.hardState()
	rn.prevSoft = rn.softState()
	return rn, nil
}

// fail records that the storage has failed. Ready will return the error.
func (rn *RawNode) fail(err error) {
	if rn.err == nil {
		rn.err = err
	}
}

func (rn *RawNode) hardState() HardState {
	return HardState{Term: rn.term, VotedFor: rn.votedFor, Commit: rn.log.committed}
}

func (rn *RawNode) softState() *SoftState {
	return &SoftState{Lead: rn.leadID, RaftState: rn.state}
}

// send appends msg to the outbound queue (msg.From is always set to rn.id).
func (rn *RawNode) send(m Message) {
	m.From = rn.id
	rn.msgs = append(rn.msgs, m)
}

// bcastRequestVote sends MsgVote to all voters.
func (rn *RawNode) bcastRequestVote(transfer bool) {
	for _, id := range rn.members.Voters {
		if id == rn.id {
			continue
		}
		rn.send(Message{
			Type:     MsgVote,
			To:       id,
			Term:     rn.term,
			Index:    rn.log.lastIndex(),
			LogTerm:  rn.log.lastTerm(),
			Transfer: transfer,
		})
	}
}

// bcastPreVote sends MsgPreVote to all voters. The probe carries term+1 — the
// term we *would* campaign at — but we do NOT adopt it: rn.term is unchanged
// until a pre-vote quorum promotes us to a real candidate. That is the whole
// point of PreVote: a probe must not move anyone's term.
func (rn *RawNode) bcastPreVote() {
	for _, id := range rn.members.Voters {
		if id == rn.id {
			continue
		}
		rn.send(Message{
			Type:    MsgPreVote,
			To:      id,
			Term:    rn.term + 1,
			Index:   rn.log.lastIndex(),
			LogTerm: rn.log.lastTerm(),
		})
	}
}

// bcastHeartbeat sends a heartbeat MsgHeartbeat to all peers.
//
// The commit index is limited to what the peer is known to have in common with us. The
// receiver does not compare its log, so if it holds other entries from an older term, it
// would commit those.
func (rn *RawNode) bcastHeartbeat() {
	for id, pr := range rn.progress {
		rn.send(Message{
			Type:    MsgHeartbeat,
			To:      id,
			Term:    rn.term,
			Commit:  min(pr.match, rn.log.committed),
			ReadSeq: rn.readSeq,
		})
	}
}

// Beat sends a heartbeat now, if this node leads. It tells the others what has been
// committed.
func (rn *RawNode) Beat() { rn.Step(Message{Type: MsgBeat, From: rn.id, To: rn.id}) }

// becomeFollower transitions to Follower state. The vote is cleared only when
// the term changes: a node votes once per term, and that has to hold after it
// hears from the winner and across a restart.
func (rn *RawNode) becomeFollower(term, lead uint64) {
	rn.state = StateFollower
	if term != rn.term {
		rn.votedFor = none
		rn.takeOver = false
	}
	rn.term = term
	rn.leadID = lead
	rn.votes = nil
	rn.progress = nil
	rn.needSnapshot = nil
	rn.successor = none
	rn.pendingReads = nil
	rn.readStates = nil
	rn.electionElapsed = 0
	rn.electionTimeout = electionTimeoutMin + rand.Intn(electionTimeoutMax-electionTimeoutMin)
}

// becomePreCandidate transitions to PreCandidate state to run a pre-election.
// Unlike becomeCandidate it deliberately does NOT increment the term and does
// NOT record a durable vote (votedFor is untouched): the pre-election asks
// "would a quorum vote for me at term+1?" without committing to that term. Only
// winning the pre-election (campaign) promotes us to a real candidate.
func (rn *RawNode) becomePreCandidate() {
	rn.state = StatePreCandidate
	rn.leadID = none
	rn.votes = map[uint64]bool{rn.id: true}
	rn.electionElapsed = 0
	rn.electionTimeout = electionTimeoutMin + rand.Intn(electionTimeoutMax-electionTimeoutMin)
}

// becomeCandidate transitions to Candidate state and votes for self.
func (rn *RawNode) becomeCandidate() {
	rn.state = StateCandidate
	rn.term++
	rn.votedFor = rn.id
	rn.leadID = none
	rn.votes = map[uint64]bool{rn.id: true}
	rn.electionElapsed = 0
	rn.electionTimeout = electionTimeoutMin + rand.Intn(electionTimeoutMax-electionTimeoutMin)
}

// becomeLeader transitions to Leader, starts to track the other members, and
// appends a no-op entry to force commit of prior-term entries.
func (rn *RawNode) becomeLeader() {
	rn.state = StateLeader
	rn.leadID = rn.id
	rn.heartbeatElapsed = 0
	rn.electionElapsed = 0
	rn.startProgress()

	// Append no-op entry to commit previous-term entries.
	rn.log.append(Entry{Term: rn.term, Index: rn.log.lastIndex() + 1})
	rn.maybeAdvanceCommit()
	rn.bcastAppend()
}

// Campaign starts an election without waiting for the election timeout.
func (rn *RawNode) Campaign() { rn.hup() }

// CampaignSoon starts an election after so many ticks, unless there is a leader by then.
func (rn *RawNode) CampaignSoon(ticks int) {
	rn.electionElapsed = rn.electionTimeout - ticks
}

// hup starts a fresh campaign in response to an election timeout. With preVote
// enabled it begins with a pre-election; without it, it campaigns directly.
func (rn *RawNode) hup() {
	switch {
	case rn.state == StateLeader:
	case rn.mayCampaign():
		rn.campaign(rn.preVote, false)
	default:
		rn.leadID = none // that much is true: we have not heard from it
	}
}

// mayCampaign reports whether this node can become leader. It has to be a voter, as far
// as it knows. And all it knows to be committed must be applied, for it to know the
// members well enough; see SetMembers.
func (rn *RawNode) mayCampaign() bool {
	return slices.Contains(rn.members.Voters, rn.id) && !rn.log.hasNextEntries() && !rn.log.hasPendingSnapshot()
}

// campaign transitions to (pre)candidate, records the self-vote, and either
// wins immediately (a single-node cluster reaches quorum on its own vote) or
// broadcasts the vote requests. Winning a pre-election recurses into the real
// election. transfer says that the leader has asked for it.
func (rn *RawNode) campaign(pre, transfer bool) {
	if pre {
		rn.becomePreCandidate()
	} else {
		rn.becomeCandidate()
	}
	if rn.hasVotes() {
		if pre {
			rn.campaign(false, transfer)
		} else {
			rn.becomeLeader()
		}
		return
	}
	if pre {
		rn.bcastPreVote()
	} else {
		rn.bcastRequestVote(transfer)
	}
}

// hasVotes reports whether a quorum has granted its votes (or pre-votes) in this election.
func (rn *RawNode) hasVotes() bool {
	return rn.members.quorum(func(id uint64) bool { return rn.votes[id] })
}

// canVote reports whether we may grant m (a MsgVote or MsgPreVote), ignoring
// log freshness (checked separately) and the CheckQuorum lease (checked before
// term adoption). A pre-vote for a strictly higher term is always grantable —
// it is hypothetical and binds nothing — which is what lets a follower that has
// already voted this term still help a legitimately-ahead peer pre-elect.
func (rn *RawNode) canVote(m Message) bool {
	switch {
	case rn.votedFor == m.From:
		return true // a repeat of a vote we already cast
	case rn.votedFor == none && rn.leadID == none:
		return true // have not voted and know of no leader this term
	case m.Type == MsgPreVote && m.Term > rn.term:
		return true // pre-vote for a future term: non-binding
	default:
		return false
	}
}

// voteRespType returns the response type paired with a vote request type.
func voteRespType(t MessageType) MessageType {
	if t == MsgPreVote {
		return MsgPreVoteResp
	}
	return MsgVoteResp
}

// Tick advances the logical clock by one tick.
func (rn *RawNode) Tick() {
	switch rn.state {
	case StateFollower, StateCandidate, StatePreCandidate:
		if rn.takeOver && rn.mayCampaign() {
			rn.takeOver = false
			rn.campaign(false, true)
			return
		}
		rn.electionElapsed++
		if rn.electionElapsed >= rn.electionTimeout {
			rn.electionElapsed = 0
			rn.Step(Message{Type: MsgHup, From: rn.id, To: rn.id})
		}
	case StateLeader:
		if rn.checkQuorum {
			rn.electionElapsed++
			if rn.electionElapsed >= rn.electionTimeout {
				rn.electionElapsed = 0
				rn.checkQuorumActive()
			}
		}
		// That may have demoted us to follower.
		if rn.state != StateLeader {
			return
		}
		rn.heartbeatElapsed++
		if rn.heartbeatElapsed >= heartbeatTimeout {
			rn.heartbeatElapsed = 0
			rn.Step(Message{Type: MsgBeat, From: rn.id, To: rn.id})
		}
	}
}

// Step processes a message and updates state.
func (rn *RawNode) Step(m Message) error {
	// Term handling. A higher term normally forces us to step down, but two
	// cases must NOT move our term:
	//
	//   - A vote/pre-vote challenger while CheckQuorum's lease holds (we still
	//     hear from a leader — electionElapsed < electionTimeout), unless it is
	//     the leader that wants the election. Reacting is
	//     the disruption PreVote+CheckQuorum exist to prevent, so we ignore it
	//     entirely: no term change, no step down, no response. The challenger
	//     rejoins via the leader's next append, or after our lease expires.
	//   - A PreVote probe (it carries a term the prober has not itself adopted)
	//     and a *granted* PreVote response (it echoes our own probe term). The
	//     higher term is adopted only when a pre-election is actually won.
	if m.Term > rn.term {
		if (m.Type == MsgVote || m.Type == MsgPreVote) && !m.Transfer &&
			rn.checkQuorum && rn.leadID != none && rn.electionElapsed < rn.electionTimeout {
			return nil
		}
		switch {
		case m.Type == MsgPreVote:
			// Do not adopt a prober's speculative term.
		case m.Type == MsgPreVoteResp && !m.Reject:
			// Granted pre-vote at our probe term; adopt on quorum win, not here.
		default:
			lead := none
			switch m.Type {
			case MsgApp, MsgHeartbeat, MsgSnap: // only a leader sends these
				lead = m.From
			}
			rn.becomeFollower(m.Term, lead)
		}
	}

	// Responses from an earlier term answer questions we are no longer asking.
	// Counting a late vote could elect a leader without a quorum in this term,
	// and a late append ack may vouch for entries that were since overwritten.
	// (Internal messages carry no term.)
	if m.Term != 0 && m.Term < rn.term {
		switch m.Type {
		case MsgVoteResp, MsgPreVoteResp, MsgAppResp, MsgHeartbeatResp:
			return nil
		}
	}

	switch m.Type {
	case MsgHup:
		rn.hup()

	case MsgBeat:
		if rn.state == StateLeader {
			rn.bcastHeartbeat()
		}

	case MsgVote, MsgPreVote:
		// Grant when the request is not stale, we may vote for this peer, and
		// its log is at least as up-to-date as ours. A grant echoes the
		// request's term (for a pre-vote that is our probe term, one above
		// ours); a reject carries our own term so the requester learns it.
		canGrant := m.Term >= rn.term && rn.canVote(m) && rn.log.isUpToDate(m.Index, m.LogTerm)
		if canGrant {
			rn.send(Message{Type: voteRespType(m.Type), To: m.From, Term: m.Term})
			if m.Type == MsgVote {
				// Only a real vote is durable and resets the election timer. A
				// pre-vote is hypothetical: recording votedFor or resetting the
				// timer would let a persistent prober suppress our own campaign.
				// leadID is deliberately NOT set — a candidate we vote for may
				// still lose; leadID is learned from a leader's MsgApp /
				// MsgHeartbeat (see TestVoteGrantDoesNotSetLeader).
				rn.votedFor = m.From
				rn.electionElapsed = 0
			}
		} else {
			rn.send(Message{Type: voteRespType(m.Type), To: m.From, Term: rn.term, Reject: true})
		}

	case MsgVoteResp:
		if rn.state != StateCandidate {
			return nil
		}
		rn.votes[m.From] = !m.Reject
		if rn.hasVotes() {
			rn.becomeLeader()
		}

	case MsgPreVoteResp:
		if rn.state != StatePreCandidate {
			return nil
		}
		rn.votes[m.From] = !m.Reject
		if rn.hasVotes() {
			// The pre-election is won; now campaign for real (adopting term+1).
			rn.campaign(false, false)
		}

	case MsgTimeoutNow:
		// With the next tick. By then all that has come with this message is applied.
		rn.takeOver = m.Term == rn.term && m.From == rn.leadID

	case MsgProp:
		if rn.state != StateLeader {
			return nil // ignore proposals on non-leaders
		}
		lastIdx := rn.log.lastIndex()
		entries := make([]Entry, len(m.Entries))
		for i, e := range m.Entries {
			entries[i] = Entry{Term: rn.term, Index: lastIdx + uint64(i) + 1, Data: e.Data}
		}
		rn.log.append(entries...)
		rn.bcastAppend()
		rn.maybeAdvanceCommit()

	case MsgApp:
		if m.Term < rn.term {
			rn.send(Message{Type: MsgAppResp, To: m.From, Term: rn.term, Reject: true,
				RejectHint: rn.log.lastIndex()})
			return nil
		}
		// A valid AppendEntries from a leader establishes authority: any Candidate
		// must step down (Raft §5.2 — candidate reverts when it sees a leader with
		// term >= its own).
		rn.becomeFollower(m.Term, m.From)
		if m.Index < rn.log.committed {
			// A delayed request for a range we have already committed, which may
			// also be compacted away. Committed entries match by definition.
			rn.send(Message{Type: MsgAppResp, To: m.From, Term: rn.term, Index: rn.log.committed})
			return nil
		}
		matched, ok := rn.log.maybeAppend(m.Index, m.LogTerm, m.Commit, m.Entries)
		if !ok {
			rn.send(Message{Type: MsgAppResp, To: m.From, Term: rn.term,
				Reject: true, Index: m.Index, RejectHint: rn.log.lastIndex()})
			return nil
		}
		rn.send(Message{Type: MsgAppResp, To: m.From, Term: rn.term, Index: matched})

	case MsgAppResp:
		if pr := rn.progress[m.From]; pr != nil {
			rn.handleAppResp(pr, m)
		}

	case MsgHeartbeat:
		if m.Term >= rn.term {
			// Like MsgApp, this proves a leader exists for the term, so a
			// (pre-)candidate gives up its campaign.
			rn.becomeFollower(m.Term, m.From)
			// Safe without a log check; see bcastHeartbeat.
			rn.log.commitTo(min(m.Commit, rn.log.lastIndex()))
		}
		rn.send(Message{Type: MsgHeartbeatResp, To: m.From, Term: rn.term, ReadSeq: m.ReadSeq})

	case MsgHeartbeatResp:
		if pr := rn.progress[m.From]; pr != nil {
			pr.active = true
			pr.paused = false
			if m.ReadSeq > pr.readAcked {
				pr.readAcked = m.ReadSeq
				rn.confirmReads()
			}
			if pr.match < rn.log.lastIndex() {
				rn.sendAppend(m.From)
			}
		}

	case MsgSnap:
		// A leader has shipped us a snapshot because our log is too far behind.
		// Step down (we're a follower now), restore the snapshot into the log,
		// and ack with our new last index so the leader can resume MsgApp from
		// snap.Index + 1.
		if m.Term < rn.term {
			rn.send(Message{Type: MsgAppResp, To: m.From, Term: rn.term, Reject: true,
				RejectHint: rn.log.lastIndex()})
			return nil
		}
		rn.becomeFollower(m.Term, m.From)
		if rn.log.restore(m.Snapshot) {
			rn.send(Message{Type: MsgAppResp, To: m.From, Term: rn.term,
				Index: rn.log.lastIndex()})
		} else {
			// We already have entries past this snapshot — tell the leader
			// where we are so it can ship MsgApp from there.
			rn.send(Message{Type: MsgAppResp, To: m.From, Term: rn.term,
				Index: rn.log.committed})
		}
	}
	return nil
}

// Propose appends commands to the leader's log and returns the position of the
// first; the others follow it. A command is committed if and only if the entry
// eventually committed at its index carries the same term; another term there
// means a later leader overwrote it.
//
// Proposing several at once saves messages, and disk writes on every node.
func (rn *RawNode) Propose(commands ...[]byte) (index, term uint64, err error) {
	if rn.state != StateLeader || rn.successor != none {
		return 0, 0, ErrNotLeader
	}
	entries := make([]Entry, len(commands))
	for i, data := range commands {
		entries[i].Data = data
	}
	index = rn.log.lastIndex() + 1
	if err := rn.Step(Message{Type: MsgProp, From: rn.id, To: rn.id, Entries: entries}); err != nil {
		return 0, 0, err
	}
	return index, rn.term, nil
}

// ReadIndex starts a linearizable read (Raft §6.4). It returns a sequence number
// that reappears in Ready.ReadStates once a quorum has confirmed this node was
// still the leader after the call; the read may then be served as soon as the
// state machine has applied the ReadState's Index.
//
// Being the leader according to local state is not enough: a partitioned leader
// keeps believing in itself until CheckQuorum fires, while the other side may
// already have elected a successor and accepted writes.
//
// Reads still pending when leadership is lost are dropped without a ReadState.
func (rn *RawNode) ReadIndex() (uint64, error) {
	if rn.state != StateLeader {
		return 0, ErrNotLeader
	}
	if t, err := rn.log.term(rn.log.committed); err != nil || t != rn.term {
		return 0, ErrLeaderNotReady
	}
	rn.readSeq++
	rn.pendingReads = append(rn.pendingReads, ReadState{Seq: rn.readSeq, Index: rn.log.committed})
	rn.bcastHeartbeat()
	rn.confirmReads() // a single-node group is its own quorum
	return rn.readSeq, nil
}

// Lead returns the current known leader ID (0 = unknown).
func (rn *RawNode) Lead() uint64 { return rn.leadID }

// Term returns the current term.
func (rn *RawNode) Term() uint64 { return rn.term }

// Applied returns the highest log index that has been applied to the state
// machine.
func (rn *RawNode) Applied() uint64 { return rn.log.applied }

// HasReady returns true if there is pending work to process.
func (rn *RawNode) HasReady() bool {
	hs := rn.hardState()
	if hs != rn.prevHard {
		return true
	}
	if rn.log.hasPendingSnapshot() {
		return true
	}
	if len(rn.log.unstableEntries()) > 0 {
		return true
	}
	if rn.log.hasNextEntries() || rn.err != nil {
		return true
	}
	if len(rn.msgs) > 0 || len(rn.readStates) > 0 || len(rn.needSnapshot) > 0 {
		return true
	}
	ss := rn.softState()
	if ss.Lead != rn.prevSoft.Lead || ss.RaftState != rn.prevSoft.RaftState {
		return true
	}
	return false
}

// Ready collects all pending work. Must call Advance(rd) after processing. An error
// comes from the storage; the node must not be used any further.
func (rn *RawNode) Ready() (Ready, error) {
	rd := Ready{}

	ss := rn.softState()
	if ss.Lead != rn.prevSoft.Lead || ss.RaftState != rn.prevSoft.RaftState {
		rd.SoftState = ss
	}

	hs := rn.hardState()
	if hs != rn.prevHard {
		rd.HardState = hs
	}

	if rn.log.hasPendingSnapshot() {
		rd.Snapshot = rn.log.pendingSnapshot
	}
	rd.Entries = rn.log.unstableEntries()
	// The commit index need not survive a crash, as the next leader works it out again.
	// But what is written along with an entry does if the entry does; see SetMembers.
	rd.MustSync = len(rd.Entries) > 0 || hs.Term != rn.prevHard.Term || hs.VotedFor != rn.prevHard.VotedFor
	rd.Messages = rn.msgs
	if rn.log.hasNextEntries() {
		var err error
		if rd.CommittedEntries, err = rn.log.nextEntries(); err != nil {
			rn.fail(err)
		}
	}
	rd.ReadStates = rn.readStates
	rd.NeedSnapshot = rn.needSnapshot

	return rd, rn.err
}

// Advance signals that the caller has processed the Ready.
func (rn *RawNode) Advance(rd Ready) {
	if rd.SoftState != nil {
		rn.prevSoft = rd.SoftState
	}
	if !IsEmptyHardState(rd.HardState) {
		rn.prevHard = rd.HardState
	}
	if !rd.Snapshot.IsEmpty() {
		rn.log.pendingSnapshot = SnapshotMetadata{}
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
	rn.readStates = nil
	rn.needSnapshot = nil
}
