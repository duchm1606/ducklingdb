package raft

import (
	"errors"
	"fmt"
	"slices"
)

var (
	errUnavailable = errors.New("raft: log entry unavailable")
	// ErrCompacted is returned when a caller requests log data that has been
	// compacted away by a snapshot. The caller should fall back to a snapshot
	// transfer.
	ErrCompacted = errors.New("raft: log compacted")
)

// LogStorage is the stable storage interface for the Raft log.
// Implemented by LSMLogStorage; also by memStorage in tests.
type LogStorage interface {
	InitialState() (HardState, error)
	FirstIndex() (uint64, error)
	LastIndex() (uint64, error)
	Term(index uint64) (uint64, error)
	Entries(lo, hi uint64) ([]Entry, error)
	AppendEntries(entries []Entry) error
	SaveHardState(hs HardState) error
	// SaveApplied durably records the last log index applied to the state machine.
	// Called after every apply batch so crash recovery can replay missing entries.
	SaveApplied(index uint64) error
	// LoadApplied returns the last durably saved applied index (0 if never saved).
	LoadApplied() (uint64, error)
	// Snapshot returns the most recent persisted snapshot, or the zero
	// Snapshot if none exists.
	Snapshot() (Snapshot, error)
	// SaveSnapshot persists snap. After this returns, FirstIndex must report
	// snap.Metadata.Index + 1 and Term(snap.Metadata.Index) must return
	// snap.Metadata.Term. Existing log entries are not deleted; callers
	// follow up with Compact to reclaim space.
	SaveSnapshot(snap Snapshot) error
	// Compact removes log entries with index ≤ compactIndex. Idempotent.
	// Must only be called after a snapshot at compactIndex (or later) has
	// been saved, otherwise the log would lose entries the state machine
	// has not yet captured.
	Compact(compactIndex uint64) error
}

// RaftLog manages the Raft log — a combination of stable entries (persisted
// in LogStorage) and unstable entries (in memory, awaiting persistence).
//
// pendingSnapshot is non-empty when a leader has sent us a snapshot via
// MsgSnap. The caller drains it via Ready() and applies it to the state
// machine; Advance() clears it.
type RaftLog struct {
	storage         LogStorage
	unstable        []Entry // entries not yet persisted; they shadow storage from unstable[0].Index up
	committed       uint64
	applied         uint64
	pendingSnapshot Snapshot
}

func newRaftLog(storage LogStorage) *RaftLog {
	lastIdx, err := storage.LastIndex()
	if err != nil {
		lastIdx = 0
	}
	firstIdx, err := storage.FirstIndex()
	if err != nil {
		firstIdx = 1
	}
	// Floor for committed/applied: a node restarting after a snapshot has
	// implicitly committed and applied everything up through the snapshot's
	// anchor index. HardState's Commit may bump us higher.
	floor := firstIdx - 1
	committed := floor
	hs, hsErr := storage.InitialState()
	if hsErr == nil && hs.Commit > committed && hs.Commit <= lastIdx {
		committed = hs.Commit
	}
	return &RaftLog{
		storage:   storage,
		committed: committed,
		applied:   floor,
	}
}

// firstIndex returns the smallest log index still independently readable.
// Indices below this are covered by a snapshot.
func (l *RaftLog) firstIndex() uint64 {
	idx, _ := l.storage.FirstIndex()
	return idx
}

// hasPendingSnapshot reports whether a snapshot is waiting to be applied.
func (l *RaftLog) hasPendingSnapshot() bool {
	return !l.pendingSnapshot.IsEmpty()
}

// restore prepares the log to receive a snapshot. The caller (RawNode) invokes
// this when MsgSnap arrives.
//
// Returns false if the snapshot is redundant: we have already committed past
// it, or our log matches the leader's at its index and so already contains
// everything it covers. Otherwise our log diverges from the leader's, the
// snapshot becomes pendingSnapshot, and the entire local log is discarded.
func (l *RaftLog) restore(snap Snapshot) bool {
	if snap.Metadata.Index <= l.committed {
		return false
	}
	if t, err := l.term(snap.Metadata.Index); err == nil && t == snap.Metadata.Term {
		l.commitTo(snap.Metadata.Index)
		return false
	}
	l.pendingSnapshot = snap
	l.committed = snap.Metadata.Index
	if l.applied < snap.Metadata.Index {
		l.applied = snap.Metadata.Index
	}
	l.unstable = nil
	return true
}

// lastIndex returns the index of the last entry (stable, unstable, or covered
// by a pending snapshot).
func (l *RaftLog) lastIndex() uint64 {
	if n := len(l.unstable); n > 0 {
		return l.unstable[n-1].Index
	}
	if l.hasPendingSnapshot() {
		return l.pendingSnapshot.Metadata.Index
	}
	idx, _ := l.storage.LastIndex()
	return idx
}

// lastTerm returns the term of the last entry.
func (l *RaftLog) lastTerm() uint64 {
	t, _ := l.term(l.lastIndex())
	return t
}

// term returns the term of the entry at index, searching unstable first, then
// pendingSnapshot, then stable storage.
func (l *RaftLog) term(index uint64) (uint64, error) {
	if index == 0 {
		return 0, nil
	}
	if len(l.unstable) > 0 {
		first := l.unstable[0].Index
		if index >= first+uint64(len(l.unstable)) {
			return 0, errUnavailable
		}
		if index >= first {
			return l.unstable[index-first].Term, nil
		}
	}
	// A pending snapshot replaces everything in storage.
	if l.hasPendingSnapshot() {
		switch snap := l.pendingSnapshot.Metadata; {
		case index == snap.Index:
			return snap.Term, nil
		case index < snap.Index:
			return 0, ErrCompacted
		default:
			return 0, errUnavailable
		}
	}
	return l.storage.Term(index)
}

// maybeAppend applies a leader's MsgApp to the log. It returns the index of the
// last entry now known to match the leader's log, or false if the log does not
// contain (prevIndex, prevTerm) and nothing was changed.
//
// Two rules here carry Raft's safety argument:
//
//   - Only a genuine conflict truncates. Messages can be delayed or duplicated,
//     so a request may describe a prefix of what we already hold; dropping the
//     rest would lose entries the leader has counted towards a quorum.
//   - Only what this message covers is acknowledged or committed. Entries we
//     hold beyond it have not been compared with the leader's log.
func (l *RaftLog) maybeAppend(prevIndex, prevTerm, commit uint64, entries []Entry) (uint64, bool) {
	if t, err := l.term(prevIndex); err != nil || t != prevTerm {
		return 0, false
	}
	for i, e := range entries {
		if t, err := l.term(e.Index); err == nil && t == e.Term {
			continue
		}
		if e.Index <= l.committed {
			panic(fmt.Sprintf("raft: leader conflicts with committed entry %d (committed=%d)", e.Index, l.committed))
		}
		l.append(entries[i:]...)
		break
	}
	matched := prevIndex + uint64(len(entries))
	l.commitTo(min(commit, matched))
	return matched, true
}

// append adds entries to the end of the log, replacing any existing suffix that
// starts at or after the first of them. Returns the last index afterwards.
func (l *RaftLog) append(entries ...Entry) uint64 {
	if len(entries) == 0 {
		return l.lastIndex()
	}
	keep := 0
	for keep < len(l.unstable) && l.unstable[keep].Index < entries[0].Index {
		keep++
	}
	// Clip so the append reallocates: a Ready may still reference the old suffix.
	l.unstable = append(slices.Clip(l.unstable[:keep]), entries...)
	return l.lastIndex()
}

// entries returns entries in [lo, hi) — lo inclusive, hi exclusive.
func (l *RaftLog) entries(lo, hi uint64) []Entry {
	if lo >= hi {
		return nil
	}
	var result []Entry
	// From stable storage, up to where unstable entries take over.
	stableMax, _ := l.storage.LastIndex()
	if len(l.unstable) > 0 {
		stableMax = min(stableMax, l.unstable[0].Index-1)
	}
	if lo <= stableMax {
		hiStable := hi
		if hiStable > stableMax+1 {
			hiStable = stableMax + 1
		}
		se, err := l.storage.Entries(lo, hiStable)
		if err != nil {
			return nil
		}
		result = append(result, se...)
		lo = stableMax + 1
	}
	// From unstable entries
	if lo < hi && len(l.unstable) > 0 {
		first := l.unstable[0].Index
		last := l.unstable[len(l.unstable)-1].Index
		if lo <= last && hi > first {
			startOff := int(lo - first)
			if startOff < 0 {
				startOff = 0
			}
			endOff := int(hi - first)
			if endOff > len(l.unstable) {
				endOff = len(l.unstable)
			}
			result = append(result, l.unstable[startOff:endOff]...)
		}
	}
	return result
}

// commitTo advances the committed index.
func (l *RaftLog) commitTo(index uint64) {
	if index > l.committed {
		l.committed = index
	}
}

// appliedTo advances the applied index.
func (l *RaftLog) appliedTo(index uint64) {
	if index > l.committed {
		panic(fmt.Sprintf("raft: appliedTo(%d) > committed(%d)", index, l.committed))
	}
	if index > l.applied {
		l.applied = index
	}
}

// nextEntries returns committed entries that have not yet been applied.
func (l *RaftLog) nextEntries() []Entry {
	off := l.applied + 1
	if l.committed >= off {
		return l.entries(off, l.committed+1)
	}
	return nil
}

// unstableEntries returns entries not yet persisted.
func (l *RaftLog) unstableEntries() []Entry {
	if len(l.unstable) == 0 {
		return nil
	}
	return l.unstable
}

// stableTo marks entries up to (index, term) as persisted.
func (l *RaftLog) stableTo(index, term uint64) {
	if len(l.unstable) == 0 {
		return
	}
	first := l.unstable[0].Index
	if index < first || index >= first+uint64(len(l.unstable)) {
		return
	}
	if l.unstable[index-first].Term != term {
		return
	}
	l.unstable = l.unstable[index-first+1:]
}

// isUpToDate returns true if (lastIndex, lastTerm) is at least as up-to-date
// as our log — used when deciding whether to grant a vote.
func (l *RaftLog) isUpToDate(lastIndex, lastTerm uint64) bool {
	myTerm := l.lastTerm()
	myIndex := l.lastIndex()
	if lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIndex >= myIndex
}

// maybeCommit advances committed to maxIndex if log[maxIndex].term == term.
// Returns true if committed index advanced.
func (l *RaftLog) maybeCommit(maxIndex, term uint64) bool {
	if maxIndex > l.committed {
		t, err := l.term(maxIndex)
		if err == nil && t == term {
			l.commitTo(maxIndex)
			return true
		}
	}
	return false
}
