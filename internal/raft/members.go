package raft

import (
	"iter"
	"slices"
)

// Members are the replicas of a group, by ID.
type Members struct {
	Voters []uint64
	// Learners get everything, but have no say in what is committed and who leads. That way
	// a new replica does not hold up the others while it does not have the data yet.
	Learners []uint64
}

func (m Members) all() iter.Seq[uint64] {
	return func(yield func(uint64) bool) {
		for _, ids := range [][]uint64{m.Voters, m.Learners} {
			for _, id := range ids {
				if !yield(id) {
					return
				}
			}
		}
	}
}

// quorum reports whether more than half of the voters agree.
func (m Members) quorum(agrees func(id uint64) bool) bool {
	n := 0
	for _, id := range m.Voters {
		if agrees(id) {
			n++
		}
	}
	return n > len(m.Voters)/2
}

// SetMembers must be called after Advance when a command that changes the members has
// been applied. With every such command the host has to see to it that
//
//   - it adds or removes at most one voter,
//   - the leader has applied everything that was in its log when it was elected, and all
//     changes that it has proposed itself, before it proposes this one.
//
// These rules make it safe that replicas go over to the new members at different times,
// as they get to apply the command. After one change, any quorum of the old members has a
// voter in common with any of the new ones. After two changes it might not. But who then
// still goes by the old members cannot be elected by them: a quorum of them has the first
// change, and one of those has the second, or its voter would not be in both. So the
// candidate has to have both in its log. With the second one it was told that the first
// is committed, and then it must have applied it before it campaigned; see mayCampaign.
func (rn *RawNode) SetMembers(m Members) {
	rn.members = m
	if rn.state != StateLeader {
		return
	}
	if !slices.Contains(m.Voters, rn.id) {
		rn.becomeFollower(rn.term, none)
		return
	}
	for id := range rn.progress {
		if !slices.Contains(m.Voters, id) && !slices.Contains(m.Learners, id) {
			delete(rn.progress, id)
		}
	}
	for _, id := range rn.startProgress() {
		rn.sendAppend(id)
	}
	// With one voter less, what we have been told may be enough.
	rn.maybeAdvanceCommit()
	rn.confirmReads()
}

// KeepsUp reports whether this node leads and the member receives entries as they are
// proposed. So it has the state machine, and lacks no more than what is under way.
func (rn *RawNode) KeepsUp(id uint64) bool {
	pr := rn.progress[id]
	return pr != nil && !pr.probing && pr.snapshot == 0
}

// TransferLeader has another voter take over the leadership. It returns false if this node
// does not lead, or if the other is not in a state to do so.
//
// Nothing can be proposed until the other has all entries and has won an election. If
// that takes longer than an election timeout, this node goes on as before.
func (rn *RawNode) TransferLeader(to uint64) bool {
	if !slices.Contains(rn.members.Voters, to) || !rn.KeepsUp(to) {
		return false
	}
	if rn.successor != to {
		rn.successor = to
		rn.electionElapsed = 0 // which counts the time until checkQuorumActive
		rn.maybeHandOver()
	}
	return true
}

// maybeHandOver tells the successor to go ahead as soon as it has everything.
func (rn *RawNode) maybeHandOver() {
	if pr := rn.progress[rn.successor]; pr != nil && pr.match == rn.log.lastIndex() {
		rn.send(Message{Type: MsgTimeoutNow, To: rn.successor, Term: rn.term})
	}
}
