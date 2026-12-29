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

// RaftLog manages the Raft log — a combination of stable entries (persisted
// in LogStorage) and unstable entries (in memory, awaiting persistence).
//
// pendingSnapshot is non-empty when a leader has sent us a snapshot via
// MsgSnap. The caller drains it via Ready() and applies it to the state
// machine; Advance() clears it.
type RaftLog struct {
	storage         *LogStorage
	unstable        []Entry // entries not yet persisted; they shadow storage from unstable[0].Index up
	committed       uint64
	applied         uint64
	pendingSnapshot SnapshotMetadata
}

func newRaftLog(storage *LogStorage) *RaftLog {
	// Whatever is no longer in the log has been committed and applied.
	floor := storage.FirstIndex() - 1
	return &RaftLog{storage: storage, committed: floor, applied: floor}
}

// firstIndex returns the smallest log index still independently readable.
// Indices below this are covered by a snapshot.
func (l *RaftLog) firstIndex() uint64 {
	if l.hasPendingSnapshot() {
		return l.pendingSnapshot.Index + 1
	}
	return l.storage.FirstIndex()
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
func (l *RaftLog) restore(snap SnapshotMetadata) bool {
	if snap.Index <= l.committed {
		return false
	}
	if t, err := l.term(snap.Index); err == nil && t == snap.Term {
		l.commitTo(snap.Index)
		return false
	}
	l.pendingSnapshot = snap
	l.committed = snap.Index
	if l.applied < snap.Index {
		l.applied = snap.Index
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
		return l.pendingSnapshot.Index
	}
	return l.storage.LastIndex()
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
		switch snap := l.pendingSnapshot; {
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

// entries returns entries in [lo, hi), and stops after maxBytes unless that is 0.
func (l *RaftLog) entries(lo, hi uint64, maxBytes int) ([]Entry, error) {
	var out []Entry
	stable := hi // where the unstable entries take over
	if len(l.unstable) > 0 {
		stable = min(hi, l.unstable[0].Index)
	}
	if lo < stable {
		var err error
		if out, err = l.storage.Entries(lo, stable, maxBytes); err != nil {
			return nil, err
		}
		lo += uint64(len(out))
	}
	size := 0
	for _, e := range out {
		size += e.size()
	}
	for ; lo >= stable && lo < hi && (size < maxBytes || maxBytes == 0); lo++ {
		e := l.unstable[lo-l.unstable[0].Index]
		out = append(out, e)
		size += e.size()
	}
	return out, nil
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

// hasNextEntries reports whether committed entries are waiting to be applied.
func (l *RaftLog) hasNextEntries() bool { return l.committed > l.applied }

// nextEntries returns committed entries that have not yet been applied.
func (l *RaftLog) nextEntries() ([]Entry, error) {
	return l.entries(l.applied+1, l.committed+1, 0)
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
