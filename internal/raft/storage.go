package raft

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/duchm1606/ducklingdb/internal/storage"
)

// What LogStorage stores under its prefix. Entries come last, so that the rest can be
// found without passing over them.
const (
	keyApplied   = "applied"   // index of the last entry applied to the state machine
	keyHardState = "hardstate" // HardState
	keyLogStart  = "logstart"  // position of the last entry that is no longer in the log
	keyLogEntry  = "zlog/"     // + index; term and data
)

// newGroupStart is where the log of every group starts. As it is not at zero, a replica
// that knows nothing cannot be mistaken for one that has seen all there is: it will ask
// for entries that nobody has, and get a snapshot instead.
var newGroupStart = SnapshotMetadata{Index: 1, Term: 1}

// LogStorage keeps the Raft state of one replica in the engine, under keys with a
// common prefix.
//
// What it writes becomes a part of a batch that the caller commits. If that fails, the
// storage must no longer be used. It is not safe for concurrent use.
type LogStorage struct {
	eng    storage.Engine
	prefix []byte

	// What the engine says, or will say when the last batch is committed. The log has
	// the entries from start.Index+1 to last.
	start SnapshotMetadata
	last  uint64
}

// OpenLogStorage reads what is stored under prefix, which may be nothing.
func OpenLogStorage(eng storage.Engine, prefix []byte) (*LogStorage, error) {
	s := &LogStorage{eng: eng, prefix: slices.Clip(prefix)}
	if err := s.load(keyLogStart, &s.start); err != nil {
		return nil, err
	}
	var err error
	s.last, err = s.findLastIndex()
	return s, err
}

func (s *LogStorage) findLastIndex() (uint64, error) {
	iter, err := s.eng.NewIterator()
	if err != nil {
		return 0, err
	}
	defer iter.Close()
	last := s.start.Index
	for ok := iter.Seek(s.entryKey(last + 1)); ok; ok = iter.Next() {
		if string(iter.Key()) != string(s.entryKey(last+1)) {
			break
		}
		last++
	}
	return last, nil
}

// StageNewGroup adds to b the initial state of a replica in a new group. All members of
// the group have to start with the same state machine.
func StageNewGroup(b storage.Batch, prefix []byte) error {
	s := &LogStorage{prefix: slices.Clip(prefix)}
	return errors.Join(
		s.stageStart(b, newGroupStart),
		s.stage(b, keyHardState, HardState{Term: newGroupStart.Term, Commit: newGroupStart.Index}))
}

func (s *LogStorage) key(name string) []byte { return append(s.prefix, name...) }

func (s *LogStorage) entryKey(index uint64) []byte {
	return binary.BigEndian.AppendUint64(s.key(keyLogEntry), index)
}

func (s *LogStorage) load(name string, into any) error {
	data, err := s.eng.Get(s.key(name))
	if errors.Is(err, storage.ErrKeyNotFound) {
		return nil
	}
	if err == nil {
		err = json.Unmarshal(data, into)
	}
	if err != nil {
		return fmt.Errorf("raft: read %s: %w", name, err)
	}
	return nil
}

func (s *LogStorage) stage(b storage.Batch, name string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	b.Put(s.key(name), data)
	return nil
}

func (s *LogStorage) InitialState() (hs HardState, err error) {
	return hs, s.load(keyHardState, &hs)
}

func (s *LogStorage) LoadApplied() (index uint64, err error) {
	return index, s.load(keyApplied, &index)
}

func (s *LogStorage) FirstIndex() uint64 { return s.start.Index + 1 }

func (s *LogStorage) LastIndex() uint64 { return s.last }

func (s *LogStorage) Term(index uint64) (uint64, error) {
	switch {
	case index < s.start.Index:
		return 0, ErrCompacted
	case index == s.start.Index:
		return s.start.Term, nil
	case index > s.last:
		return 0, errUnavailable
	}
	e, err := s.entry(index)
	return e.Term, err
}

func (s *LogStorage) entry(index uint64) (Entry, error) {
	data, err := s.eng.Get(s.entryKey(index))
	if err != nil {
		return Entry{}, fmt.Errorf("raft: read entry %d: %w", index, err)
	}
	if len(data) < 8 {
		return Entry{}, fmt.Errorf("raft: entry %d is damaged", index)
	}
	return Entry{Term: binary.BigEndian.Uint64(data), Index: index, Data: data[8:]}, nil
}

func (s *LogStorage) Entries(lo, hi uint64, maxBytes int) ([]Entry, error) {
	if lo <= s.start.Index {
		return nil, ErrCompacted
	}
	var out []Entry
	for size := 0; lo < hi && (size < maxBytes || maxBytes == 0); lo++ {
		e, err := s.entry(lo)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
		size += e.size()
	}
	return out, nil
}

// StageReady adds to b what rd says has to be persisted.
//
// If there is a snapshot, b must also replace the state machine, so a crash leaves
// either the old state or the new one and never a state machine that disagrees with its
// log. The whole log goes, not just the part the snapshot covers: RaftLog.restore only
// asks for it when the local log does not match the leader's at the snapshot index,
// which means anything above that index diverges too.
//
// The last of the new entries becomes the end of the log. Anything stored above it is
// a suffix that a new leader has overwritten.
func (s *LogStorage) StageReady(b storage.Batch, rd Ready) error {
	if !rd.Snapshot.IsEmpty() {
		s.stageDeleteEntries(b, s.FirstIndex(), s.last)
		if err := s.stageStart(b, rd.Snapshot); err != nil {
			return err
		}
	}
	if !IsEmptyHardState(rd.HardState) {
		if err := s.stage(b, keyHardState, rd.HardState); err != nil {
			return err
		}
	}
	if len(rd.Entries) == 0 {
		return nil
	}
	for _, e := range rd.Entries {
		b.Put(s.entryKey(e.Index), append(binary.BigEndian.AppendUint64(nil, e.Term), e.Data...))
	}
	last := rd.Entries[len(rd.Entries)-1].Index
	s.stageDeleteEntries(b, last+1, s.last)
	s.last = last
	return nil
}

func (s *LogStorage) stageDeleteEntries(b storage.Batch, first, last uint64) {
	for i := first; i <= last; i++ {
		b.Delete(s.entryKey(i))
	}
}

// StageApplied records index as applied in the batch that carries the effects of
// applying it, so the two can never disagree after a crash.
func (s *LogStorage) StageApplied(b storage.Batch, index uint64) error {
	return s.stage(b, keyApplied, index)
}

// StageCompact removes the entries up to index, which must have been applied.
func (s *LogStorage) StageCompact(b storage.Batch, index uint64) error {
	term, err := s.Term(index)
	if err != nil {
		return err
	}
	s.stageDeleteEntries(b, s.FirstIndex(), index)
	s.start = SnapshotMetadata{Index: index, Term: term}
	return s.stage(b, keyLogStart, s.start)
}

// stageStart adds an empty log that starts at the given position, up to which everything
// has been applied.
func (s *LogStorage) stageStart(b storage.Batch, at SnapshotMetadata) error {
	s.start, s.last = at, at.Index
	return errors.Join(s.stage(b, keyLogStart, at), s.StageApplied(b, at.Index))
}
