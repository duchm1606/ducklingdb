package raft

import (
	"errors"
	"slices"
	"testing"
)

// elect makes a node the leader of a network in which nobody leads yet.
func (nt *testNetwork) elect(id uint64) *testNode {
	n := nt.nodes[id]
	n.t.Helper()
	n.Campaign()
	nt.settle()
	if n.state != StateLeader {
		n.t.Fatalf("precondition: node %d was not elected", id)
	}
	return n
}

// change has the leader change the members, and waits until all have gone over to them.
func (nt *testNetwork) change(leader *testNode, m Members) {
	leader.t.Helper()
	if _, _, err := leader.Propose(membersCommand(m)); err != nil {
		leader.t.Fatal(err)
	}
	nt.settle()
	leader.Beat()
	nt.settle()
}

// A group grows from one to three replicas and loses the first, without an interruption.
func TestReplaceAllMembers(t *testing.T) {
	nt := newTestNetwork(t, 1)
	leader := nt.elect(1)
	for id := uint64(2); id <= 3; id++ {
		nt.nodes[id] = newTestNode(t, id, []uint64{1}, 0)
		voters := leader.members.Voters
		nt.change(leader, Members{Voters: voters, Learners: []uint64{id}})
		if !leader.KeepsUp(id) {
			t.Fatalf("learner %d does not keep up", id)
		}
		nt.change(leader, Members{Voters: append(slices.Clone(voters), id)})
	}

	if _, _, err := leader.Propose([]byte("under way")); err != nil {
		t.Fatal(err)
	}
	if !leader.TransferLeader(3) {
		t.Fatal("the leadership cannot be transferred")
	}
	if _, _, err := leader.Propose([]byte("late")); !errors.Is(err, ErrNotLeader) {
		t.Errorf("proposed something during the transfer: %v", err)
	}
	nt.settle()
	nt.nodes[3].Tick()
	nt.settle()
	leader = nt.nodes[3]
	if leader.state != StateLeader || nt.nodes[1].leadID != 3 {
		t.Fatal("node 3 does not lead right away")
	}
	nt.change(leader, Members{Voters: []uint64{2, 3}})
	nt.partition(1)
	if _, _, err := leader.Propose([]byte("after")); err != nil {
		t.Fatal(err)
	}
	nt.settle()
	if got := leader.machine[len(leader.machine)-1]; got != "after" {
		t.Errorf("the last command is %q, although all members that are left can be reached", got)
	}
}

// A learner cannot help to commit anything, or to elect a leader, and does not try to
// become one. But it can tell when it has lost touch.
func TestLearnerHasNoSay(t *testing.T) {
	nt := newTestNetwork(t, 1, 2, 3)
	leader := nt.elect(1)
	nt.change(leader, Members{Voters: []uint64{1, 2}, Learners: []uint64{3}})
	nt.partition(2)
	index, _, err := leader.Propose([]byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leader.ReadIndex(); err != nil {
		t.Fatal(err)
	}
	nt.settle()
	if got := nt.nodes[3].log.lastIndex(); got != index {
		t.Errorf("precondition: the learner has entries up to %d, want %d", got, index)
	}
	if leader.log.committed >= index || len(leader.pendingReads) != 1 {
		t.Error("the leader went ahead with the consent of a learner")
	}
	for range 3 * electionTimeoutMax {
		nt.tickAll()
	}
	if leader.state == StateLeader {
		t.Error("the leader stays although it can only reach a learner")
	}
	if n := nt.nodes[3]; n.state != StateFollower || n.leadID != none {
		t.Errorf("the learner is in state %d and believes that %d leads", n.state, n.leadID)
	}
}

// A replica has been told that a change of members is committed, but did not get to apply
// it before a crash. As long as it goes by the old members, it must not become leader. If
// more than one change has been made since, it could be elected by replicas that do not
// know what others have committed.
func TestNoCampaignBeforeMembersAreKnown(t *testing.T) {
	n := newTestNode(t, 2, []uint64{1, 2, 3}, 1,
		Entry{Term: 1, Index: 1, Data: membersCommand(Members{Voters: []uint64{1, 2, 3, 4}})})
	n.log.commitTo(1)
	n.Campaign()
	if n.state != StateFollower || len(n.msgs) > 0 {
		t.Fatal("campaigned among the old members")
	}
	n.process()
	n.Campaign()
	if len(n.msgs) != 3 {
		t.Errorf("asks %d others for their votes, want 3", len(n.msgs))
	}
}

// The voter that goes last had yet to answer. Without it no answer is missing.
func TestRemovalCommitsWhatFollows(t *testing.T) {
	nt := newTestNetwork(t, 1, 2)
	leader := nt.elect(1)
	if _, _, err := leader.Propose(membersCommand(Members{Voters: []uint64{1}})); err != nil {
		t.Fatal(err)
	}
	rd := leader.process()
	if _, _, err := leader.Propose([]byte("x")); err != nil {
		t.Fatal(err)
	}
	nt.partition(2)
	leader.process()
	if _, err := leader.ReadIndex(); err != nil {
		t.Fatal(err)
	}
	reads := len(leader.pendingReads)
	for _, m := range rd.Messages { // node 2 gets the first command, but not the second
		nt.nodes[2].Step(m)
	}
	for _, m := range nt.nodes[2].process().Messages {
		leader.Step(m)
	}
	leader.process()
	if reads != 1 || len(leader.pendingReads) != 0 {
		t.Errorf("%d reads waited for node 2 while it was a member, and %d still do", reads, len(leader.pendingReads))
	}
	leader.process()
	if got := leader.machine[len(leader.machine)-1]; got != "x" {
		t.Errorf("the last command is %q, want x", got)
	}
}

// A removal is in the log of the replica it is for when that is elected. It completes it
// and leaves.
func TestLeaderInheritsItsRemoval(t *testing.T) {
	nt := newTestNetwork(t, 1, 2, 3)
	leader := nt.elect(1)
	if _, _, err := leader.Propose(membersCommand(Members{Voters: []uint64{1, 3}})); err != nil {
		t.Fatal(err)
	}
	for _, m := range leader.process().Messages {
		if m.To == 2 {
			nt.nodes[2].Step(m)
		}
	}
	nt.partition(1)
	nt.nodes[2].process()
	for range 10 * electionTimeoutMax {
		nt.tickAll()
	}
	if got := membersAfter(nil, nt.nodes[2].machine).Voters; !slices.Equal(got, []uint64{1, 3}) {
		t.Fatalf("node 2 believes that the voters are %v", got)
	}
	if nt.nodes[2].state == StateLeader {
		t.Error("node 2 leads a group that it is not in")
	}
}

// The successor cannot be reached. Then all goes on as before.
func TestTransferIsGivenUp(t *testing.T) {
	nt := newTestNetwork(t, 1, 2, 3)
	leader := nt.elect(1)
	nt.partition(2)
	if !leader.TransferLeader(2) {
		t.Fatal("the leader already knows that node 2 is gone")
	}
	for range electionTimeoutMax {
		nt.tickAll()
	}
	if _, _, err := leader.Propose([]byte("x")); err != nil {
		t.Fatalf("propose after the transfer has failed: %v", err)
	}
	for range electionTimeoutMax {
		nt.tickAll()
	}
	if leader.TransferLeader(2) {
		t.Error("tries the same again, although node 2 has not answered since")
	}
}
