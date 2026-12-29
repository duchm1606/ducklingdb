package raft

import (
	"testing"
)

func emptyLog(t *testing.T) *RaftLog { return newRaftLog(newTestNode(t, 1, []uint64{1}, 0).storage) }

func TestRaftLogAppendAndRetrieve(t *testing.T) {
	l := emptyLog(t)
	e1 := Entry{Term: 1, Index: 1, Data: []byte("a")}
	e2 := Entry{Term: 1, Index: 2, Data: []byte("b")}
	l.append(e1, e2)
	if l.lastIndex() != 2 {
		t.Fatalf("want lastIndex=2, got %d", l.lastIndex())
	}
	ents, err := l.entries(1, 3, 0)
	if err != nil || len(ents) != 2 || string(ents[0].Data) != "a" {
		t.Fatalf("unexpected entries: %v", ents)
	}
}

func TestRaftLogTerm(t *testing.T) {
	l := emptyLog(t)
	l.append(Entry{Term: 2, Index: 1})
	term, err := l.term(1)
	if err != nil || term != 2 {
		t.Fatalf("want term=2, got term=%d err=%v", term, err)
	}
	_, err = l.term(99)
	if err == nil {
		t.Fatal("expected error for out-of-range index")
	}
}

func TestRaftLogCommitAndNextEntries(t *testing.T) {
	l := emptyLog(t)
	l.append(Entry{Term: 1, Index: 1}, Entry{Term: 1, Index: 2}, Entry{Term: 1, Index: 3})
	l.commitTo(2)
	next, err := l.nextEntries()
	if err != nil || len(next) != 2 {
		t.Fatalf("want 2 committed entries, got %d", len(next))
	}
	l.appliedTo(2)
	if l.hasNextEntries() {
		t.Fatal("want no entries after appliedTo(2)")
	}
}

func TestRaftLogUnstableAndStableTo(t *testing.T) {
	l := emptyLog(t)
	l.append(Entry{Term: 1, Index: 1}, Entry{Term: 1, Index: 2})
	unstable := l.unstableEntries()
	if len(unstable) != 2 {
		t.Fatalf("want 2 unstable entries, got %d", len(unstable))
	}
	l.stableTo(2, 1)
	if len(l.unstableEntries()) != 0 {
		t.Fatal("want 0 unstable entries after stableTo")
	}
}

func TestRaftLogIsUpToDate(t *testing.T) {
	l := emptyLog(t)
	l.append(Entry{Term: 2, Index: 1}, Entry{Term: 2, Index: 2})
	// Same term, same index: up to date
	if !l.isUpToDate(2, 2) {
		t.Fatal("same term+index should be up to date")
	}
	// Higher term: up to date
	if !l.isUpToDate(1, 3) {
		t.Fatal("higher term should be up to date")
	}
	// Same term, lower index: not up to date
	if l.isUpToDate(1, 2) {
		t.Fatal("same term lower index should NOT be up to date")
	}
}

func TestRaftLogStableToTermCheck(t *testing.T) {
	l := emptyLog(t)
	l.append(Entry{Term: 1, Index: 1}, Entry{Term: 1, Index: 2})
	// Wrong term: should be a no-op
	l.stableTo(2, 99)
	if len(l.unstableEntries()) != 2 {
		t.Fatal("stableTo with wrong term should not remove entries")
	}
	// Correct term: should remove entries
	l.stableTo(2, 1)
	if len(l.unstableEntries()) != 0 {
		t.Fatal("stableTo with correct term should remove all entries")
	}
}
