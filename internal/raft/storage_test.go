package raft

import (
	"errors"
	"reflect"
	"testing"
)

func TestLogStorageStartsEmpty(t *testing.T) {
	s := newTestNode(t, 1, []uint64{1}, 0).storage
	if s.FirstIndex() != 1 || s.LastIndex() != 0 {
		t.Fatalf("the log is [%d, %d], want it empty from 1", s.FirstIndex(), s.LastIndex())
	}
	if hs, err := s.InitialState(); err != nil || !IsEmptyHardState(hs) {
		t.Fatalf("hard state is %+v, %v, want nothing", hs, err)
	}
}

// checkLog compares what the storage says now, and after it is opened again, with the
// entries expected in the log. The one before them is at start.
func checkLog(t *testing.T, n *testNode, start SnapshotMetadata, want ...Entry) {
	t.Helper()
	reopened, err := OpenLogStorage(n.storage.eng, n.storage.prefix)
	if err != nil {
		t.Fatal(err)
	}
	for name, s := range map[string]*LogStorage{"in use": n.storage, "reopened": reopened} {
		last := start.Index + uint64(len(want))
		if s.FirstIndex() != start.Index+1 || s.LastIndex() != last {
			t.Fatalf("%s: the log is [%d, %d], want [%d, %d]", name, s.FirstIndex(), s.LastIndex(), start.Index+1, last)
		}
		if term, err := s.Term(start.Index); err != nil || term != start.Term {
			t.Fatalf("%s: the term before the log is %d, %v, want %d", name, term, err, start.Term)
		}
		if start.Index > 0 {
			if _, err := s.Term(start.Index - 1); !errors.Is(err, ErrCompacted) {
				t.Fatalf("%s: the term of a discarded entry: %v, want ErrCompacted", name, err)
			}
			if _, err := s.Entries(start.Index, last+1, 0); !errors.Is(err, ErrCompacted) {
				t.Fatalf("%s: reading a discarded entry: %v, want ErrCompacted", name, err)
			}
		}
		got, err := s.Entries(start.Index+1, last+1, 0)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: got %+v, %v, want %+v", name, got, err, want)
		}
		if _, err := s.Term(last + 1); err == nil {
			t.Fatalf("%s: an entry after the last has a term", name)
		}
	}
}

func TestLogStorageKeepsTheLog(t *testing.T) {
	entry := func(index, term uint64) Entry {
		return Entry{Index: index, Term: term, Data: []byte{byte(index), byte(term)}}
	}
	n := newTestNode(t, 1, []uint64{1}, 1)
	stage := func(rd Ready) {
		t.Helper()
		b := n.storage.eng.NewBatch()
		if err := errors.Join(n.storage.StageReady(b, rd), b.Commit()); err != nil {
			t.Fatal(err)
		}
	}

	stage(Ready{Entries: []Entry{entry(1, 1), entry(2, 1), entry(3, 1)}})
	stage(Ready{Entries: []Entry{entry(4, 1), entry(5, 1)}})
	checkLog(t, n, SnapshotMetadata{}, entry(1, 1), entry(2, 1), entry(3, 1), entry(4, 1), entry(5, 1))

	// A new leader overwrites a suffix with a shorter one.
	stage(Ready{Entries: []Entry{entry(3, 2), entry(4, 2)}})
	checkLog(t, n, SnapshotMetadata{}, entry(1, 1), entry(2, 1), entry(3, 2), entry(4, 2))

	n.compact(3)
	checkLog(t, n, SnapshotMetadata{Index: 3, Term: 2}, entry(4, 2))
	n.compact(4)
	checkLog(t, n, SnapshotMetadata{Index: 4, Term: 2})

	// A snapshot leaves nothing of a log that disagrees with it, however long that is.
	stage(Ready{Entries: []Entry{entry(5, 2), entry(6, 2), entry(7, 2)}})
	stage(Ready{HardState: HardState{Term: 4, Commit: 6}, Snapshot: SnapshotMetadata{Index: 6, Term: 3}})
	checkLog(t, n, SnapshotMetadata{Index: 6, Term: 3})
	if applied, err := n.storage.LoadApplied(); err != nil || applied != 6 {
		t.Fatalf("applied is %d, %v after a snapshot at 6", applied, err)
	}
}

func TestLogStorageEntriesStopAtTheLimit(t *testing.T) {
	n := newTestNode(t, 1, []uint64{1}, 1,
		Entry{Term: 1, Index: 1, Data: make([]byte, 1000)}, Entry{Term: 1, Index: 2, Data: make([]byte, 1000)}, Entry{Term: 1, Index: 3})
	for limit, want := range map[int]int{1: 1, 1000: 1, 1500: 2, 5000: 3, 0: 3} {
		if got, err := n.storage.Entries(1, 4, limit); err != nil || len(got) != want {
			t.Errorf("limit %d: got %d entries, %v, want %d", limit, len(got), err, want)
		}
	}
}

func TestHardStateSurvivesARestart(t *testing.T) {
	n := newTestNode(t, 1, []uint64{1, 2, 3}, 4)
	n.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 5})
	n.process()
	n.restart()
	if n.term != 5 || n.votedFor != 2 {
		t.Fatalf("term %d, voted for %d, want 5 and 2", n.term, n.votedFor)
	}
}
