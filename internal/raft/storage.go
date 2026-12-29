package raft

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/storage"
)

var (
	keyRaftHardState    = keys.Local("raft/hardstate")
	keyRaftApplied      = keys.Local("raft/applied")
	keyRaftLogPrefix    = keys.Local("raft/log/")
	keyRaftSnapshotMeta = keys.Local("raft/snapshot/meta")
	keyRaftSnapshotData = keys.Local("raft/snapshot/data")
)

// snapshotMetaJSON is the persisted form of SnapshotMetadata.
// We split snapshot metadata from its (potentially large) data blob so
// FirstIndex/Term can be answered cheaply without loading the full snapshot.
type snapshotMetaJSON struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
}

var _ LogStorage = (*LSMLogStorage)(nil)

func raftLogKey(index uint64) []byte {
	key := make([]byte, len(keyRaftLogPrefix)+8)
	copy(key, keyRaftLogPrefix)
	binary.BigEndian.PutUint64(key[len(keyRaftLogPrefix):], index)
	return key
}

// LSMLogStorage persists Raft log entries and HardState in the LSM engine.
type LSMLogStorage struct {
	eng storage.Engine

	// lastIdx caches LastIndex(). Not guarded by a mutex: LSMLogStorage is
	// driven exclusively from the Replica's run() goroutine, the same
	// single-threaded discipline the RawNode relies on.
	lastIdx      uint64
	lastIdxValid bool
}

// NewLSMLogStorage creates a LogStorage backed by the given engine.
func NewLSMLogStorage(eng storage.Engine) *LSMLogStorage {
	return &LSMLogStorage{eng: eng}
}

func (s *LSMLogStorage) InitialState() (HardState, error) {
	data, err := s.eng.Get(keyRaftHardState)
	if err != nil {
		if errors.Is(err, storage.ErrKeyNotFound) {
			return HardState{}, nil
		}
		return HardState{}, fmt.Errorf("raft: read HardState: %w", err)
	}
	var hs HardState
	if err := json.Unmarshal(data, &hs); err != nil {
		return HardState{}, fmt.Errorf("raft: unmarshal HardState: %w", err)
	}
	return hs, nil
}

// StageReady adds to b what rd says has to be persisted, other than a snapshot. If b
// is not committed after that, s must no longer be used.
func (s *LSMLogStorage) StageReady(b storage.Batch, rd Ready) error {
	if !IsEmptyHardState(rd.HardState) {
		if err := stageHardState(b, rd.HardState); err != nil {
			return err
		}
	}
	return s.stageEntries(b, rd.Entries)
}

func stageHardState(b storage.Batch, hs HardState) error {
	data, err := json.Marshal(hs)
	if err != nil {
		return err
	}
	b.Put(keyRaftHardState, data)
	return nil
}

func (s *LSMLogStorage) FirstIndex() (uint64, error) {
	// After a snapshot at index N, log indices 1..N are compacted away.
	// FirstIndex is the smallest index still independently readable from the log;
	// the snapshot covers everything below it.
	snap, err := s.loadSnapshotMeta()
	if err != nil {
		return 0, err
	}
	if snap.Index > 0 {
		return snap.Index + 1, nil
	}
	return 1, nil
}

// LastIndex returns the highest index the log can answer for.
//
// The result is cached. The uncached form opened an engine iterator and scanned
// the whole raft-log key range on every call, and it is called several times per
// Ready cycle (becomeLeader, sendAppend, MsgApp handling, MsgHeartbeatResp) at
// 100Hz. Since an iterator now snapshots the memtable, each of those calls also
// copied it — turning a hot path into an O(memtable) copy.
//
// The cache is invalidated by anything that can change the answer: stageEntries
// raises it, Compact and SaveSnapshot invalidate it.
func (s *LSMLogStorage) LastIndex() (uint64, error) {
	if s.lastIdxValid {
		return s.lastIdx, nil
	}
	last, err := s.scanLastIndex()
	if err != nil {
		return 0, err
	}
	s.lastIdx, s.lastIdxValid = last, true
	return last, nil
}

func (s *LSMLogStorage) scanLastIndex() (uint64, error) {
	iter, err := s.eng.NewIterator()
	if err != nil {
		return 0, err
	}
	defer iter.Close()

	var last uint64
	for iter.Seek(keyRaftLogPrefix); iter.Valid(); iter.Next() {
		k := iter.Key()
		if len(k) < len(keyRaftLogPrefix)+8 || string(k[:len(keyRaftLogPrefix)]) != string(keyRaftLogPrefix) {
			break
		}
		idx := binary.BigEndian.Uint64(k[len(keyRaftLogPrefix):])
		if idx > last {
			last = idx
		}
	}
	// If the log has been fully compacted past, the snapshot's index is the
	// effective last index — callers asking "where does the log end" should
	// see the snapshot anchor, not zero.
	snap, err := s.loadSnapshotMeta()
	if err != nil {
		return 0, err
	}
	if snap.Index > last {
		last = snap.Index
	}
	return last, nil
}

func (s *LSMLogStorage) Term(index uint64) (uint64, error) {
	// The snapshot's anchor index has its term recorded separately — the
	// underlying log entry has been compacted away.
	snap, err := s.loadSnapshotMeta()
	if err != nil {
		return 0, err
	}
	if snap.Index > 0 && index == snap.Index {
		return snap.Term, nil
	}
	if snap.Index > 0 && index < snap.Index {
		return 0, ErrCompacted
	}
	data, err := s.eng.Get(raftLogKey(index))
	if err != nil {
		return 0, errUnavailable
	}
	var e Entry
	if err := json.Unmarshal(data, &e); err != nil {
		return 0, err
	}
	return e.Term, nil
}

func (s *LSMLogStorage) Entries(lo, hi uint64) ([]Entry, error) {
	result := make([]Entry, 0, hi-lo)
	for i := lo; i < hi; i++ {
		data, err := s.eng.Get(raftLogKey(i))
		if err != nil {
			return nil, fmt.Errorf("raft: entry %d not found: %w", i, err)
		}
		var e Entry
		if err := json.Unmarshal(data, &e); err != nil {
			return nil, err
		}
		result = append(result, e)
	}
	return result, nil
}

// StageApplied records index as applied in the batch that carries the effects of
// applying it, so the two can never disagree after a crash.
func StageApplied(b storage.Batch, index uint64) {
	b.Put(keyRaftApplied, binary.BigEndian.AppendUint64(nil, index))
}

func (s *LSMLogStorage) LoadApplied() (uint64, error) {
	data, err := s.eng.Get(keyRaftApplied)
	if err != nil {
		if errors.Is(err, storage.ErrKeyNotFound) {
			return 0, nil
		}
		return 0, err
	}
	if len(data) != 8 {
		return 0, nil
	}
	return binary.BigEndian.Uint64(data), nil
}

// stageEntries writes entries and makes the last of them the end of the log.
//
// Anything previously stored above that index is a suffix a new leader has
// overwritten. It is deleted in the same batch: left behind, it would come back
// as live log the next time LastIndex is read.
func (s *LSMLogStorage) stageEntries(b storage.Batch, entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	oldLast, err := s.LastIndex()
	if err != nil {
		return err
	}
	for _, e := range entries {
		data, err := json.Marshal(e)
		if err != nil {
			return err
		}
		b.Put(raftLogKey(e.Index), data)
	}
	last := entries[len(entries)-1].Index
	for i := last + 1; i <= oldLast; i++ {
		b.Delete(raftLogKey(i))
	}
	s.lastIdx, s.lastIdxValid = last, true
	return nil
}

// loadSnapshotMeta reads the persisted snapshot metadata. Returns the zero
// SnapshotMetadata (Index=0) if no snapshot exists.
func (s *LSMLogStorage) loadSnapshotMeta() (SnapshotMetadata, error) {
	data, err := s.eng.Get(keyRaftSnapshotMeta)
	if err != nil {
		if errors.Is(err, storage.ErrKeyNotFound) {
			return SnapshotMetadata{}, nil
		}
		return SnapshotMetadata{}, fmt.Errorf("raft: read snapshot meta: %w", err)
	}
	var m snapshotMetaJSON
	if err := json.Unmarshal(data, &m); err != nil {
		return SnapshotMetadata{}, fmt.Errorf("raft: unmarshal snapshot meta: %w", err)
	}
	return SnapshotMetadata{Index: m.Index, Term: m.Term}, nil
}

// Snapshot returns the most recent persisted snapshot, or the zero Snapshot.
func (s *LSMLogStorage) Snapshot() (Snapshot, error) {
	meta, err := s.loadSnapshotMeta()
	if err != nil {
		return Snapshot{}, err
	}
	if meta.Index == 0 {
		return Snapshot{}, nil
	}
	data, err := s.eng.Get(keyRaftSnapshotData)
	if err != nil {
		if errors.Is(err, storage.ErrKeyNotFound) {
			// Metadata exists but data is missing — treat as no snapshot.
			// In a healthy system this should not happen; defensive.
			return Snapshot{}, nil
		}
		return Snapshot{}, fmt.Errorf("raft: read snapshot data: %w", err)
	}
	return Snapshot{Metadata: meta, Data: data}, nil
}

// SaveSnapshot persists a snapshot this node took of its own state machine. The
// log above snap.Metadata.Index stays valid.
func (s *LSMLogStorage) SaveSnapshot(snap Snapshot) error {
	b := s.eng.NewBatch()
	if err := stageSnapshotRecord(b, snap); err != nil {
		return err
	}
	// A snapshot anchor can raise LastIndex past any live log key.
	s.lastIdxValid = false
	if err := b.Commit(); err != nil {
		return fmt.Errorf("raft: write snapshot: %w", err)
	}
	return nil
}

// StageSnapshot makes a snapshot received from the leader this node's entire
// Raft state: the snapshot record, the commit and applied index, and an empty log. b
// must also contain the matching state machine contents, so a crash leaves either the
// old state or the new one and never a state machine that disagrees with its log.
//
// The whole log goes, not just the part the snapshot covers. RaftLog.restore
// only asks for an install when the local log does not match the leader's at the
// snapshot index, which means anything above that index diverges too.
func (s *LSMLogStorage) StageSnapshot(b storage.Batch, hs HardState, snap Snapshot) error {
	hs.Commit = snap.Metadata.Index
	if err := stageHardState(b, hs); err != nil {
		return err
	}
	if err := stageSnapshotRecord(b, snap); err != nil {
		return err
	}
	StageApplied(b, snap.Metadata.Index)
	logKeys, err := s.logKeysThrough(math.MaxUint64)
	if err != nil {
		return err
	}
	for _, k := range logKeys {
		b.Delete(k)
	}
	s.lastIdx, s.lastIdxValid = snap.Metadata.Index, true
	return nil
}

func stageSnapshotRecord(b storage.Batch, snap Snapshot) error {
	if snap.IsEmpty() {
		return errors.New("raft: cannot save empty snapshot")
	}
	meta, err := json.Marshal(snapshotMetaJSON{Index: snap.Metadata.Index, Term: snap.Metadata.Term})
	if err != nil {
		return err
	}
	b.Put(keyRaftSnapshotData, snap.Data)
	b.Put(keyRaftSnapshotMeta, meta)
	return nil
}

// Compact deletes log entries with index ≤ compactIndex. Idempotent; safe to
// call with an index that's already been compacted past.
//
// Walks the on-disk log keys via the iterator rather than blind-deleting
// 1..compactIndex so a re-run after partial completion only revisits live
// entries.
func (s *LSMLogStorage) Compact(compactIndex uint64) error {
	if compactIndex == 0 {
		return nil
	}
	toDelete, err := s.logKeysThrough(compactIndex)
	if err != nil {
		return err
	}
	if len(toDelete) == 0 {
		return nil
	}
	// Compaction removes log keys, so the cached maximum may no longer exist.
	s.lastIdxValid = false
	b := s.eng.NewBatch()
	for _, k := range toDelete {
		b.Delete(k)
	}
	if err := b.Commit(); err != nil {
		return fmt.Errorf("raft: compact to %d: %w", compactIndex, err)
	}
	return nil
}

// logKeysThrough returns the engine keys of every stored log entry with an
// index ≤ last.
func (s *LSMLogStorage) logKeysThrough(last uint64) ([][]byte, error) {
	iter, err := s.eng.NewIterator()
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var found [][]byte
	for iter.Seek(keyRaftLogPrefix); iter.Valid(); iter.Next() {
		k := iter.Key()
		if len(k) < len(keyRaftLogPrefix)+8 ||
			string(k[:len(keyRaftLogPrefix)]) != string(keyRaftLogPrefix) {
			break
		}
		idx := binary.BigEndian.Uint64(k[len(keyRaftLogPrefix):])
		if idx > last {
			break
		}
		// The iterator may reuse the slice on Next.
		found = append(found, bytes.Clone(k))
	}
	return found, nil
}
