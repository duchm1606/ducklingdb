package raft

import (
	"testing"
)

func newLeader(t *testing.T, entries ...Entry) *testNode {
	t.Helper()
	n := newTestNode(t, 1, []uint64{1, 2, 3}, 1, entries...)
	n.becomeCandidate()
	n.becomeLeader()
	return n
}

func messagesTo(rd Ready, to uint64, typ MessageType) (out []Message) {
	for _, m := range rd.Messages {
		if m.To == to && m.Type == typ {
			out = append(out, m)
		}
	}
	return out
}

// A leader that does not know where a follower's log ends asks one question at a time.
// Once it does, it sends what it gets without waiting for answers.
func TestReplicationDoesNotWaitOnceTheLogsAgree(t *testing.T) {
	n := newLeader(t)
	if got := messagesTo(n.process(), 2, MsgApp); len(got) != 1 {
		t.Fatalf("%d messages after the election, want 1", len(got))
	}
	n.Propose([]byte("a"))
	if got := messagesTo(n.process(), 2, MsgApp); len(got) != 0 {
		t.Fatalf("sent %+v before the first question was answered", got)
	}
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 2, Index: 1})
	n.Propose([]byte("b"))
	n.Propose([]byte("c"))
	next := uint64(2)
	for _, m := range messagesTo(n.process(), 2, MsgApp) {
		for _, e := range m.Entries {
			if e.Index != next {
				t.Errorf("entry %d was sent when it was the turn of %d", e.Index, next)
			}
			next++
		}
	}
	if next != 5 {
		t.Errorf("entries up to %d were sent, want 4", next-1)
	}
}

// If a message is lost, the follower rejects the next. The leader then goes back once,
// even though all the messages after the lost one are rejected too.
func TestLostEntriesAreSentAgain(t *testing.T) {
	n := newLeader(t)
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 2, Index: 1})
	for range 3 {
		n.Propose([]byte("x"))
	}
	n.process()
	// Entry 2 was lost, so 3 and 4 are rejected.
	for index := uint64(2); index <= 3; index++ {
		n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 2, Index: index, Reject: true, RejectHint: 1})
	}
	got := messagesTo(n.process(), 2, MsgApp)
	if len(got) != 1 || got[0].Index != 1 || len(got[0].Entries) != 3 {
		t.Fatalf("sent %+v, want entries 2 to 4 once", got)
	}
}

// If the last message is lost, there is no other to be rejected. A heartbeat finds out.
func TestLossOfTheLastMessageIsNoticed(t *testing.T) {
	leader := newLeader(t)
	follower := newTestNode(t, 2, []uint64{1, 2, 3}, 1)
	exchange := func() {
		for range 5 {
			for _, m := range leader.process().Messages {
				if m.To == 2 {
					follower.Step(m)
				}
			}
			for _, m := range follower.process().Messages {
				leader.Step(m)
			}
		}
	}
	exchange()
	leader.Propose([]byte("x"))
	leader.process() // and is lost

	leader.Step(Message{Type: MsgBeat})
	exchange()
	if got := follower.log.lastIndex(); got != 2 {
		t.Fatalf("the follower's log ends at %d, want 2", got)
	}
}

func TestEntriesAreSentInPieces(t *testing.T) {
	var entries []Entry
	for i := range uint64(5) {
		entries = append(entries, Entry{Term: 1, Index: i + 1, Data: make([]byte, maxAppendBytes/2)})
	}
	n := newLeader(t, entries...)
	n.process()
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 2, Index: 5, Reject: true, RejectHint: 0})
	pieces := 0
	for next := uint64(1); next <= 6; pieces++ {
		got := messagesTo(n.process(), 2, MsgApp)
		if len(got) != 1 || got[0].Index != next-1 || len(got[0].Entries) == 0 || len(got[0].Entries) > 2 {
			t.Fatalf("at entry %d: got %d messages: %+v", next, len(got), got)
		}
		next += uint64(len(got[0].Entries))
		n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 2, Index: next - 1})
	}
	if pieces != 3 {
		t.Errorf("6 entries were sent in %d pieces, want 3", pieces)
	}
}

// A heartbeat must not tell a follower to commit entries it has not been compared on:
// it may hold others from an older term at these positions, and would commit those.
func TestHeartbeatCommitsOnlyWhatIsKnownToMatch(t *testing.T) {
	n := newLeader(t, Entry{Term: 1, Index: 1}, Entry{Term: 1, Index: 2})
	n.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: 2, Index: 3})
	n.process()
	if n.log.committed != 3 {
		t.Fatalf("committed is %d, want 3", n.log.committed)
	}
	n.Step(Message{Type: MsgBeat})
	rd := n.process()
	for to, want := range map[uint64]uint64{2: 0, 3: 3} {
		if got := messagesTo(rd, to, MsgHeartbeat); len(got) != 1 || got[0].Commit != want {
			t.Errorf("node %d gets %+v, want one heartbeat with commit %d", to, got, want)
		}
	}
}

// Entries of earlier terms are not safe on a quorum by themselves (Raft §5.4.2).
func TestOldEntriesAreCommittedWithANewOne(t *testing.T) {
	n := newLeader(t, Entry{Term: 1, Index: 1}, Entry{Term: 1, Index: 2})
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 2, Index: 2})
	if n.log.committed != 0 {
		t.Fatalf("committed %d with entries of term 1 only", n.log.committed)
	}
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 2, Index: 3})
	if n.log.committed != 3 {
		t.Fatalf("committed is %d after a quorum has entry 3 of term 2", n.log.committed)
	}
}
