package raft

import (
	"reflect"
	"testing"
)

// A follower that has nothing in common with the leader takes over the snapshot, and
// goes on from there.
func TestSnapshotReplacesTheLog(t *testing.T) {
	n := newTestNode(t, 1, []uint64{1, 2}, 5, Entry{Term: 1, Index: 1}, Entry{Term: 1, Index: 2})
	n.received = []string{"state"}
	at := SnapshotMetadata{Index: 10, Term: 4}
	n.Step(Message{Type: MsgSnap, From: 2, To: 1, Term: 5, Snapshot: at})

	rd := n.process()
	if rd.Snapshot != at {
		t.Fatalf("the snapshot to install is %+v, want %+v", rd.Snapshot, at)
	}
	if m := appendResp(t, rd); m.Reject || m.Index != 10 {
		t.Fatalf("answered with %+v, want to have everything up to 10", m)
	}
	checkLog(t, n, at)

	next := Entry{Term: 5, Index: 11, Data: []byte("next")}
	n.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 5, Index: 10, LogTerm: 4, Commit: 11, Entries: []Entry{next}})
	n.process()
	checkLog(t, n, at, next)
	if want := []string{"state", "next"}; !reflect.DeepEqual(n.machine, want) {
		t.Fatalf("the state machine is %q, want %q", n.machine, want)
	}
}

// What has been committed must not be replaced by something older, and what the log
// already contains need not be.
func TestUselessSnapshotIsNotInstalled(t *testing.T) {
	entries := []Entry{{Term: 1, Index: 1}, {Term: 1, Index: 2}, {Term: 1, Index: 3}}
	for name, m := range map[string]Message{
		"already committed": {Term: 5, Snapshot: SnapshotMetadata{Index: 1, Term: 1}},
		"in the log":        {Term: 5, Snapshot: SnapshotMetadata{Index: 3, Term: 1}},
		"from a past term":  {Term: 4, Snapshot: SnapshotMetadata{Index: 9, Term: 1}},
	} {
		n := newTestNode(t, 1, []uint64{1, 2}, 5, entries...)
		n.Step(Message{Type: MsgHeartbeat, From: 2, To: 1, Term: 5, Commit: 2})
		m.Type, m.From, m.To = MsgSnap, 2, 1
		n.Step(m)
		if rd := n.process(); !rd.Snapshot.IsEmpty() {
			t.Errorf("%s: installs %+v", name, rd.Snapshot)
		}
		if n.log.lastIndex() != 3 {
			t.Errorf("%s: the log ends at %d, want 3", name, n.log.lastIndex())
		}
	}
}

func TestLaggingFollowerIsCaughtUpWithASnapshot(t *testing.T) {
	nt := newTestNetwork(t, 1, 2, 3)
	leader := stabilizeLeader(t, nt)
	lagging := pickFollower(t, nt, leader)
	nt.partition(lagging)
	n := nt.nodes[leader]
	for _, c := range []string{"a", "b", "c"} {
		n.Propose([]byte(c))
		nt.settle()
	}
	n.compact(n.CompactableIndex())
	n.Propose([]byte("d"))
	nt.settle()

	nt.heal(lagging)
	for range 3 * heartbeatTimeout {
		nt.tickAll()
		nt.settle()
	}
	if got, want := nt.nodes[lagging].machine, []string{"a", "b", "c", "d"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the follower has %q, want %q", got, want)
	}
	if nt.snapshots != 1 {
		t.Fatalf("%d snapshots were sent, want 1", nt.snapshots)
	}
}

// The host may decide that this is not the time for a snapshot. When the follower has got
// the start of the log in the meantime, it does not need one any more.
func TestFollowerIsAskedAgainBeforeEachSnapshot(t *testing.T) {
	n := newLeader(t, Entry{Term: 1, Index: 8})
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 2, Index: 8, Reject: true, RejectHint: 0})
	if rd := n.process(); !reflect.DeepEqual(rd.NeedSnapshot, []uint64{2}) {
		t.Fatalf("snapshots are needed for %v, want 2", rd.NeedSnapshot)
	}
	n.Step(Message{Type: MsgHeartbeatResp, From: 2, To: 1, Term: 2})
	rd := n.process()
	if got := messagesTo(rd, 2, MsgApp); len(rd.NeedSnapshot) != 0 || len(got) != 1 || got[0].Index != 9 {
		t.Fatalf("got %+v and snapshots are needed for %v; want to ask whether the follower has everything", got, rd.NeedSnapshot)
	}
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 2, Index: 9, Reject: true, RejectHint: 7})
	rd = n.process()
	if got := messagesTo(rd, 2, MsgApp); len(rd.NeedSnapshot) != 0 || len(got) != 1 || got[0].Index != 7 {
		t.Fatalf("got %+v and snapshots are needed for %v; want what follows on 7", got, rd.NeedSnapshot)
	}
}

// startLaggingSnapshot returns a leader that has just started to send follower 2 a
// snapshot, in a group where 3 has everything.
func startLaggingSnapshot(t *testing.T) (*testNode, Message) {
	n := newTestNode(t, 1, []uint64{1, 2, 3}, 1, Entry{Term: 1, Index: 8})
	n.becomeCandidate()
	n.becomeLeader()
	n.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: 2, Index: n.log.lastIndex()})
	n.process()
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 2, Index: n.log.lastIndex() - 1, Reject: true, RejectHint: 0})
	if rd := n.process(); !reflect.DeepEqual(rd.NeedSnapshot, []uint64{2}) {
		t.Fatalf("snapshots are needed for %v, want 2", rd.NeedSnapshot)
	}
	m, ok := n.StartSnapshot(2)
	if want := (SnapshotMetadata{Index: 9, Term: 2}); !ok || m.Snapshot != want {
		t.Fatalf("the snapshot is %+v (%v), want one at %+v", m.Snapshot, ok, want)
	}
	return n, m
}

// While a snapshot is under way, the entries that follow on it have to stay. Else the
// follower would need another one as soon as it has it.
func TestLogIsKeptForASnapshotUnderWay(t *testing.T) {
	n, m := startLaggingSnapshot(t)
	n.Propose([]byte("a"), []byte("b"))
	n.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: 2, Index: n.log.lastIndex()})
	n.process()
	if got := n.CompactableIndex(); got != m.Snapshot.Index {
		t.Fatalf("the log can be discarded up to %d, want %d", got, m.Snapshot.Index)
	}
	n.SnapshotSent(m, true)
	if got, want := n.CompactableIndex(), n.log.applied; got != want {
		t.Fatalf("afterwards the log can be discarded up to %d, want %d", got, want)
	}
	// The follower gets the rest right away.
	for _, m := range n.process().Messages {
		if m.To == 2 && m.Type == MsgApp && m.Index == 9 && len(m.Entries) == 2 {
			return
		}
	}
	t.Fatal("the entries after the snapshot were not sent")
}

// A leader that has never heard from a member does not know what it has. It has to ask
// when the member is back, as the log may still have all that was missed.
func TestFollowerBackInTimeNeedsNoSnapshot(t *testing.T) {
	nt := newTestNetwork(t, 1, 2, 3)
	old := stabilizeLeader(t, nt)
	nt.nodes[old].Propose([]byte("a"))
	for range 2 * heartbeatTimeout {
		nt.tickAll()
	}
	for id, n := range nt.nodes {
		if n.log.applied < 2 {
			t.Fatalf("node %d has not applied a", id)
		}
		n.compact(2)
	}

	nt.partition(old)
	for range 3 * electionTimeoutMax { // time to elect another, and to notice that one is gone
		nt.tickAll()
	}
	for id, n := range nt.nodes {
		if id != old && n.state == StateLeader {
			n.Propose([]byte("b"))
		}
	}
	nt.settle()
	nt.heal(old)
	for range 3 * heartbeatTimeout {
		nt.tickAll()
		nt.settle()
	}
	if got, want := nt.nodes[old].machine, []string{"a", "b"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the follower has %q, want %q", got, want)
	}
	if nt.snapshots != 0 {
		t.Fatalf("%d snapshots were sent, want none", nt.snapshots)
	}
}

// While a follower is getting a snapshot, it needs no second one. If the first gets lost,
// the leader asks again what the follower has: it may have come by the state some other
// way, as a split can create it.
func TestLostSnapshot(t *testing.T) {
	for name, tc := range map[string]struct {
		has           uint64
		needsSnapshot bool
	}{
		"nothing": {0, true}, "the start of the log": {8, false},
	} {
		n, m := startLaggingSnapshot(t)
		answer := Message{Type: MsgHeartbeatResp, From: 2, To: 1, Term: 2}
		n.Step(answer)
		if rd := n.process(); len(rd.NeedSnapshot)+len(rd.Messages) != 0 {
			t.Fatalf("%s: the follower gets %+v and snapshots %v while one is under way", name, rd.Messages, rd.NeedSnapshot)
		}
		n.SnapshotSent(m, false)
		if rd := n.process(); len(rd.NeedSnapshot)+len(rd.Messages) != 0 {
			t.Fatalf("%s: tried again without a sign of life", name)
		}
		n.Step(answer)
		question := messagesTo(n.process(), 2, MsgApp)
		if len(question) != 1 {
			t.Fatalf("%s: got %+v, want one question", name, question)
		}
		n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 2, Index: question[0].Index, Reject: true, RejectHint: tc.has})
		rd := n.process()
		if got := len(rd.NeedSnapshot) > 0; got != tc.needsSnapshot {
			t.Errorf("%s: a snapshot is needed: %v, want %v", name, got, tc.needsSnapshot)
		}
		if got := messagesTo(rd, 2, MsgApp); !tc.needsSnapshot && (len(got) != 1 || got[0].Index != 8) {
			t.Errorf("%s: got %+v, want what follows on 8", name, got)
		}
	}
}
