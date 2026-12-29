package raft

import "testing"

// These tests pin the log-matching half of Raft safety: a follower may only
// acknowledge, commit and apply entries it knows are identical to the leader's.
// The transport may drop, duplicate, delay and reorder messages, so each test
// drives a follower with one hostile but legal message sequence.

// followerWithLog returns node 1 of a three-node group at term, with entries
// already persisted.
func followerWithLog(t *testing.T, term uint64, entries ...Entry) *testNode {
	t.Helper()
	return newTestNode(t, 1, []uint64{1, 2, 3}, term, entries...)
}

func appendResp(t *testing.T, rd Ready) Message {
	t.Helper()
	for _, m := range rd.Messages {
		if m.Type == MsgAppResp {
			return m
		}
	}
	t.Fatal("follower sent no MsgAppResp")
	return Message{}
}

// A follower holding a divergent tail must not acknowledge that tail. Reporting
// lastIndex() makes the leader count entries the follower does not have, and
// commit them without a real quorum.
func TestFollowerAcksOnlyEntriesItVerified(t *testing.T) {
	rn := followerWithLog(t, 2,
		Entry{Term: 1, Index: 1, Data: []byte("a")},
		Entry{Term: 2, Index: 2, Data: []byte("divergent")},
		Entry{Term: 2, Index: 3, Data: []byte("divergent")})

	rn.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 3, Index: 1, LogTerm: 1, Commit: 3})

	if got := rn.log.committed; got != 1 {
		t.Errorf("committed = %d, want 1: entries 2 and 3 never matched the leader", got)
	}
	if got := appendResp(t, rn.process()).Index; got != 1 {
		t.Errorf("acknowledged index %d, want 1", got)
	}
}

// A delayed duplicate of an earlier append must not discard entries that were
// acknowledged since: the leader may already have committed them on our ack.
func TestDelayedAppendKeepsAcknowledgedEntries(t *testing.T) {
	for _, persisted := range []bool{false, true} {
		rn := followerWithLog(t, 1, Entry{Term: 1, Index: 1, Data: []byte("a")})
		e2 := Entry{Term: 1, Index: 2, Data: []byte("b")}
		e3 := Entry{Term: 1, Index: 3, Data: []byte("c")}

		rn.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 1, Index: 1, LogTerm: 1, Entries: []Entry{e2, e3}})
		if persisted {
			rn.process()
		}
		rn.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 1, Index: 1, LogTerm: 1, Entries: []Entry{e2}})

		if got := rn.log.lastIndex(); got != 3 {
			t.Errorf("persisted=%v: lastIndex = %d after a delayed append, want 3", persisted, got)
		}
	}
}

// When a new leader overwrites a conflicting suffix, the old entries must be
// gone from every view: what is applied in the same cycle, what the log reports
// afterwards, and what a restart reads back.
func TestConflictingAppendReplacesPersistedTail(t *testing.T) {
	rn := followerWithLog(t, 1,
		Entry{Term: 1, Index: 1, Data: []byte("a")},
		Entry{Term: 1, Index: 2, Data: []byte("stale")},
		Entry{Term: 1, Index: 3, Data: []byte("stale")},
		Entry{Term: 1, Index: 4, Data: []byte("stale")})

	rn.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 2, Index: 1, LogTerm: 1, Commit: 2,
		Entries: []Entry{{Term: 2, Index: 2, Data: []byte("new")}}})
	rd := rn.process()

	for _, e := range rd.CommittedEntries {
		if string(e.Data) == "stale" {
			t.Errorf("handed overwritten entry %d to the state machine", e.Index)
		}
	}
	if got := rn.log.lastIndex(); got != 2 {
		t.Errorf("lastIndex = %d after the conflict was resolved, want 2", got)
	}
	rn.restart()
	if got := rn.log.lastIndex(); got != 2 {
		t.Errorf("after restart lastIndex = %d, want 2: the stale tail was left on disk", got)
	}
}

// One vote per term, even across a restart. Hearing from the elected leader must
// not erase the vote, or a delayed MsgVote elects a second leader in that term.
func TestVoteSurvivesContactFromLeader(t *testing.T) {
	rn := followerWithLog(t, 4)
	rn.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 5})
	rn.process()
	rn.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 5})
	rn.process()

	rn.restart()
	rn.Step(Message{Type: MsgVote, From: 3, To: 1, Term: 5})
	for _, m := range rn.process().Messages {
		if m.Type == MsgVoteResp && !m.Reject {
			t.Fatal("voted for node 3 after already voting for node 2 in term 5")
		}
	}
}

// A follower whose log is as long as the leader's but ends differently must
// still converge. Backing up to the follower's last index would retry the same
// mismatching position forever.
func TestEquallyLongDivergentLogConverges(t *testing.T) {
	leader := followerWithLog(t, 2,
		Entry{Term: 1, Index: 1}, Entry{Term: 2, Index: 2, Data: []byte("new")}, Entry{Term: 2, Index: 3, Data: []byte("new")})
	follower := followerWithLog(t, 1,
		Entry{Term: 1, Index: 1}, Entry{Term: 1, Index: 2, Data: []byte("old")}, Entry{Term: 1, Index: 3, Data: []byte("old")})
	follower.id = 2
	leader.becomeCandidate()
	leader.becomeLeader()

	for range 20 {
		for _, m := range leader.process().Messages {
			if m.To == 2 {
				follower.Step(m)
			}
		}
		for _, m := range follower.process().Messages {
			leader.Step(m)
		}
	}
	for i := uint64(1); i <= leader.log.lastIndex(); i++ {
		want, _ := leader.log.term(i)
		if got, err := follower.log.term(i); err != nil || got != want {
			t.Fatalf("entry %d: follower has term %d (err=%v), leader has %d", i, got, err, want)
		}
	}
}

// Votes are only valid in the term they were cast for.
func TestVoteFromEarlierTermIsNotCounted(t *testing.T) {
	rn := followerWithLog(t, 5)
	rn.becomeCandidate() // term 6
	rn.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 5})
	if rn.state == StateLeader {
		t.Fatal("won term 6 with a vote from term 5")
	}
}

// A read is released only by acknowledgements sent after it was requested.
func TestReadIndexNeedsFreshQuorum(t *testing.T) {
	rn := followerWithLog(t, 1, Entry{Term: 1, Index: 1})
	rn.becomeCandidate()
	rn.becomeLeader() // term 2, no-op at index 2

	if _, err := rn.ReadIndex(); err != ErrLeaderNotReady {
		t.Fatalf("before committing in its own term ReadIndex returned %v, want ErrLeaderNotReady", err)
	}
	rn.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 2, Index: 2})
	rn.process()

	seq, err := rn.ReadIndex()
	if err != nil {
		t.Fatal(err)
	}
	if got := rn.process().ReadStates; len(got) != 0 {
		t.Fatalf("read released without asking anyone: %+v", got)
	}
	rn.Step(Message{Type: MsgHeartbeatResp, From: 2, To: 1, Term: 2, ReadSeq: seq - 1})
	if got := rn.process().ReadStates; len(got) != 0 {
		t.Fatalf("read released by a heartbeat sent before it: %+v", got)
	}
	rn.Step(Message{Type: MsgHeartbeatResp, From: 2, To: 1, Term: 2, ReadSeq: seq})
	if got := rn.process().ReadStates; len(got) != 1 || got[0] != (ReadState{Seq: seq, Index: 2}) {
		t.Fatalf("got %+v, want one ReadState{%d, 2}", got, seq)
	}
}
