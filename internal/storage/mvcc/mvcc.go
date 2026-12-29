// Package mvcc keeps multiple timestamped versions of each key on top of a plain
// key-value engine, together with the write intents of unfinished transactions.
//
// A write is a read-modify-write of several engine keys. Callers must ensure that
// writes to the same key do not run concurrently; on a replica, all of them
// happen on the loop that applies the Raft log.
package mvcc

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/duchm1606/ducklingdb/internal/storage"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
)

// ErrWriteIntent is the sentinel for write-intent conflicts. Callers that need
// the details use errors.As with *WriteIntentError.
var ErrWriteIntent = errors.New("mvcc: write intent")

// Intent is an uncommitted write that stands in someone's way.
type Intent struct {
	Key       []byte
	Txn       TxnMeta
	Timestamp hlc.Timestamp
}

// WriteIntentError reports the intents of other transactions that an operation
// ran into. A scan lists every one in its span, so that a transaction that left
// many behind can be dealt with once rather than key by key.
type WriteIntentError struct {
	Intents []Intent
}

func (e *WriteIntentError) Error() string {
	first := e.Intents[0]
	return fmt.Sprintf("mvcc: write intent on %q by txn %x at %s (%d in total)",
		first.Key, first.Txn.ID[:4], first.Timestamp, len(e.Intents))
}

// Is reports that WriteIntentError matches the ErrWriteIntent sentinel.
func (e *WriteIntentError) Is(target error) bool { return target == ErrWriteIntent }

func intentAt(key []byte, meta MVCCMetadata) Intent {
	return Intent{Key: bytes.Clone(key), Txn: *meta.Txn, Timestamp: meta.Timestamp}
}

// ErrWriteTooOld is the sentinel for write-timestamp-too-old conflicts.
// Callers use errors.Is for detection and errors.As to recover the
// existing committed timestamp they need to push past.
var ErrWriteTooOld = errors.New("mvcc: write timestamp too old")

// WriteTooOldError is returned when the requested write timestamp is at or below
// that of an already committed version. Writing there would change what readers
// between the two timestamps have already seen. The way out is to retry above
// ExistingTimestamp.
type WriteTooOldError struct {
	Key                []byte
	RequestedTimestamp hlc.Timestamp
	ExistingTimestamp  hlc.Timestamp
}

// Error implements the error interface.
func (e *WriteTooOldError) Error() string {
	return fmt.Sprintf("mvcc: write too old on %q: requested %s, existing %s",
		e.Key, e.RequestedTimestamp, e.ExistingTimestamp)
}

// Is reports that WriteTooOldError matches the ErrWriteTooOld sentinel.
func (e *WriteTooOldError) Is(target error) bool { return target == ErrWriteTooOld }

// ErrReadUncertainty is the sentinel for uncertainty-window conflicts.
var ErrReadUncertainty = errors.New("mvcc: read uncertainty")

// UncertaintyError reports a version in the reader's uncertainty window
// (ReadTimestamp, MaxTimestamp]. The clock that produced it may have been running
// ahead of the reader's, so it may have been written before the read began even
// though its timestamp is later. Ignoring it could hide a write the client
// already knows about; the reader has to move its timestamp past it instead.
type UncertaintyError struct {
	Key               []byte
	ReadTimestamp     hlc.Timestamp
	MaxTimestamp      hlc.Timestamp
	ExistingTimestamp hlc.Timestamp
}

// Error implements error.
func (e *UncertaintyError) Error() string {
	return fmt.Sprintf("mvcc: uncertainty on %q: read at %s with max %s, existing %s",
		e.Key, e.ReadTimestamp, e.MaxTimestamp, e.ExistingTimestamp)
}

// Is reports sentinel equivalence for errors.Is.
func (e *UncertaintyError) Is(target error) bool { return target == ErrReadUncertainty }

// MVCC value encoding: a 1-byte tag prefix distinguishes live values from
// tombstones. The LSM engine stores raw bytes and doesn't know about MVCC,
// so we encode the distinction into the value itself.
const (
	mvccValueTagLive      byte = 0x01
	mvccValueTagTombstone byte = 0x00
)

// encodeMVCCValue wraps a user value with the live tag.
func encodeMVCCValue(value []byte) []byte {
	out := make([]byte, 1+len(value))
	out[0] = mvccValueTagLive
	copy(out[1:], value)
	return out
}

// encodeMVCCTombstone returns the single-byte tombstone marker.
func encodeMVCCTombstone() []byte {
	return []byte{mvccValueTagTombstone}
}

// decodeMVCCValue strips the tag prefix. Returns (value, isTombstone).
func decodeMVCCValue(raw []byte) ([]byte, bool) {
	if len(raw) == 0 || raw[0] == mvccValueTagTombstone {
		return nil, true
	}
	return raw[1:], false
}

// ReadOptions configures an MVCC read.
type ReadOptions struct {
	// Txn is the reading transaction's ID, or nil. A transaction always sees its
	// own latest write, whatever the timestamps.
	Txn *TxnID
	// MaxTimestamp is the upper end of the reader's uncertainty window; see
	// UncertaintyError. Zero means the reader is certain of its timestamp.
	MaxTimestamp hlc.Timestamp
	// MaxKeys limits how many results a scan returns. Zero means no limit.
	MaxKeys int64
}

// limit is the highest timestamp at which a version can matter to the read.
func (o ReadOptions) limit(ts hlc.Timestamp) hlc.Timestamp {
	if ts.Less(o.MaxTimestamp) {
		return o.MaxTimestamp
	}
	return ts
}

// MVCCGet returns the newest version of key visible at timestamp, or
// storage.ErrKeyNotFound.
func MVCCGet(engine storage.Engine, key []byte, timestamp hlc.Timestamp, opts ReadOptions) ([]byte, error) {
	metaVal, err := engine.Get(EncodeMeta(key))
	if err != nil {
		return nil, err // including ErrKeyNotFound: never written
	}
	meta, err := DecodeMetadata(metaVal)
	if err != nil {
		return nil, err
	}

	// Inline values live outside the version history, at timestamp zero.
	if timestamp.IsEmpty() {
		if meta.IsInline() {
			return bytes.Clone(meta.InlineValue), nil
		}
		return nil, storage.ErrKeyNotFound
	}

	limit := opts.limit(timestamp)
	own := meta.intentOf(opts.Txn)
	if own || (!meta.HasIntent() && meta.Timestamp.LessEq(limit)) {
		// The version we need is the newest one, so no iterator is required.
		if !own && timestamp.Less(meta.Timestamp) {
			return nil, &UncertaintyError{bytes.Clone(key), timestamp, opts.MaxTimestamp, meta.Timestamp}
		}
		if meta.Timestamp.IsEmpty() {
			return nil, storage.ErrKeyNotFound // only an inline value
		}
		raw, err := engine.Get(Encode(MVCCKey{Key: key, Timestamp: meta.Timestamp}))
		if err != nil {
			return nil, missingVersion(key, meta.Timestamp, err)
		}
		return liveValue(raw)
	}
	if meta.HasIntent() && meta.Timestamp.LessEq(limit) {
		return nil, &WriteIntentError{Intents: []Intent{intentAt(key, meta)}}
	}

	iter, err := engine.NewIterator()
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	return readBelow(iter, key, timestamp, limit, opts)
}

// missingVersion describes metadata that points at a version which is not there.
// It must not be mistaken for the key being absent.
func missingVersion(key []byte, ts hlc.Timestamp, cause error) error {
	return fmt.Errorf("mvcc: version of %q at %s: %v", key, ts, cause)
}

func liveValue(raw []byte) ([]byte, error) {
	value, deleted := decodeMVCCValue(raw)
	if deleted {
		return nil, storage.ErrKeyNotFound
	}
	return bytes.Clone(value), nil
}

// readBelow returns the newest version of key at or below limit, or an
// UncertaintyError if that version is above the read timestamp. The caller has
// checked that there is no intent in that range.
func readBelow(iter storage.Iterator, key []byte, timestamp, limit hlc.Timestamp, opts ReadOptions) ([]byte, error) {
	// Timestamps are encoded in descending order, so the first entry at or after
	// (key, limit) is the newest version that is not above limit.
	if !iter.Seek(Encode(MVCCKey{Key: key, Timestamp: limit})) {
		return nil, storage.ErrKeyNotFound
	}
	found, versioned, err := Decode(iter.Key())
	if err != nil {
		return nil, err
	}
	if !versioned || !bytes.Equal(found.Key, key) {
		return nil, storage.ErrKeyNotFound
	}
	if timestamp.Less(found.Timestamp) {
		return nil, &UncertaintyError{bytes.Clone(key), timestamp, opts.MaxTimestamp, found.Timestamp}
	}
	return liveValue(iter.Value())
}

// MVCCPut writes a new version of key at timestamp. If txn is non-nil the write is
// an intent, invisible to others until the transaction commits.
//
// The zero timestamp stores an inline value instead: a single, unversioned one.
func MVCCPut(engine storage.Engine, key []byte, timestamp hlc.Timestamp, value []byte, txn *TxnMeta) error {
	if timestamp.IsEmpty() {
		return writeMeta(engine, key, MVCCMetadata{
			InlineValue: append([]byte{}, value...),
			KeyBytes:    int64(len(key)),
			ValBytes:    int64(len(value)),
		})
	}
	return writeVersion(engine, key, timestamp, encodeMVCCValue(value), txn)
}

// MVCCDelete writes a tombstone version at the given timestamp, under the same
// rules as MVCCPut.
func MVCCDelete(engine storage.Engine, key []byte, timestamp hlc.Timestamp, txn *TxnMeta) error {
	return writeVersion(engine, key, timestamp, encodeMVCCTombstone(), txn)
}

// MVCCDeleteInline removes an inline value.
func MVCCDeleteInline(engine storage.Engine, key []byte) error {
	return engine.Delete(EncodeMeta(key))
}

// readMeta returns the metadata of key, which is zero if the key has never existed.
func readMeta(engine storage.Engine, key []byte) (MVCCMetadata, error) {
	data, err := engine.Get(EncodeMeta(key))
	if errors.Is(err, storage.ErrKeyNotFound) {
		return MVCCMetadata{}, nil
	}
	if err != nil {
		return MVCCMetadata{}, err
	}
	return DecodeMetadata(data)
}

// MVCCLastCommit returns the timestamp of the newest version of key. It is zero if
// there is none, or if the newest version is an intent.
func MVCCLastCommit(engine storage.Engine, key []byte) (hlc.Timestamp, error) {
	meta, err := readMeta(engine, key)
	if err != nil || meta.HasIntent() {
		return hlc.Timestamp{}, err
	}
	return meta.Timestamp, nil
}

func writeMeta(engine storage.Engine, key []byte, meta MVCCMetadata) error {
	data, err := meta.Encode()
	if err != nil {
		return err
	}
	return engine.Put(EncodeMeta(key), data)
}

// writeVersion adds an encoded value or tombstone to key's history.
func writeVersion(engine storage.Engine, key []byte, timestamp hlc.Timestamp, raw []byte, txn *TxnMeta) error {
	old, err := readMeta(engine, key)
	if err != nil {
		return err
	}
	switch {
	case txn != nil && old.intentOf(&txn.ID):
		if txn.Seq < old.Txn.Seq {
			return nil // a delayed duplicate of a write this one has superseded
		}
		// The intent may have been pushed past the timestamp its owner knows
		// about, and must not move back below a reader it was pushed for.
		if timestamp.Less(old.Timestamp) {
			timestamp = old.Timestamp
		}
		// A transaction has one intent per key. Leaving the previous version
		// behind would make it look committed.
		if !timestamp.Equal(old.Timestamp) {
			if err := engine.Delete(Encode(MVCCKey{Key: key, Timestamp: old.Timestamp})); err != nil {
				return err
			}
		}
	case old.HasIntent():
		return &WriteIntentError{Intents: []Intent{intentAt(key, old)}}
	case !old.Timestamp.IsEmpty() && timestamp.LessEq(old.Timestamp):
		return &WriteTooOldError{bytes.Clone(key), timestamp, old.Timestamp}
	}

	if err := engine.Put(Encode(MVCCKey{Key: key, Timestamp: timestamp}), raw); err != nil {
		return err
	}
	_, deleted := decodeMVCCValue(raw)
	return writeMeta(engine, key, MVCCMetadata{
		Timestamp: timestamp,
		Deleted:   deleted,
		Txn:       txn,
		KeyBytes:  int64(len(key)),
		ValBytes:  int64(len(raw) - 1),
	})
}

// KeyValue is a single result from MVCCScan.
type KeyValue struct {
	Key   []byte
	Value []byte
}

// MVCCScan returns the key-value pairs in [start, end) visible at timestamp. A nil
// end means the end of the keyspace. If other transactions' intents are in the
// way, the error lists all of them.
func MVCCScan(engine storage.Engine, start, end []byte, timestamp hlc.Timestamp, opts ReadOptions) ([]KeyValue, error) {
	var results []KeyValue
	var intents []Intent
	limit := opts.limit(timestamp)
	err := forEachKey(engine, start, end, func(iter storage.Iterator, key []byte, meta MVCCMetadata) (bool, error) {
		var value []byte
		var err error
		switch {
		case meta.intentOf(opts.Txn):
			value, err = readBelow(iter, key, meta.Timestamp, meta.Timestamp, opts)
		case meta.HasIntent() && meta.Timestamp.LessEq(limit):
			intents = append(intents, intentAt(key, meta))
			return true, nil
		default:
			value, err = readBelow(iter, key, timestamp, limit, opts)
		}
		if errors.Is(err, storage.ErrKeyNotFound) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		results = append(results, KeyValue{Key: key, Value: value})
		return opts.MaxKeys == 0 || int64(len(results)) < opts.MaxKeys, nil
	})
	if err != nil {
		return nil, err
	}
	if len(intents) > 0 {
		return nil, &WriteIntentError{Intents: intents}
	}
	return results, nil
}

// MVCCChanged reports whether anyone other than txn has committed a write to
// [start, end) at a timestamp in (from, to]. If not, whatever was read there at
// from is still what a read at to would find. An intent in that range leaves the
// answer open and is returned as a WriteIntentError.
func MVCCChanged(engine storage.Engine, start, end []byte, from, to hlc.Timestamp, txn *TxnID) (bool, error) {
	var intents []Intent
	changed := false
	err := forEachKey(engine, start, end, func(iter storage.Iterator, key []byte, meta MVCCMetadata) (bool, error) {
		own := meta.intentOf(txn)
		switch {
		case own:
			// Our intent hides the committed versions below it, and one of them
			// may be newer than our read.
		case meta.Timestamp.LessEq(from):
			return true, nil
		case meta.HasIntent() && meta.Timestamp.LessEq(to):
			intents = append(intents, intentAt(key, meta))
			return true, nil
		}
		for ok := iter.Seek(Encode(MVCCKey{Key: key, Timestamp: to})); ok; ok = iter.Next() {
			found, versioned, err := Decode(iter.Key())
			if err != nil {
				return false, err
			}
			if !versioned || !bytes.Equal(found.Key, key) {
				break
			}
			if own && found.Timestamp.Equal(meta.Timestamp) {
				continue
			}
			changed = from.Less(found.Timestamp)
			break
		}
		return !changed, nil
	})
	if err == nil && !changed && len(intents) > 0 {
		err = &WriteIntentError{Intents: intents}
	}
	return changed, err
}

// forEachKey calls fn for every key in [start, end) that has metadata, until fn
// returns false or an error. fn may move the iterator.
func forEachKey(engine storage.Engine, start, end []byte,
	fn func(iter storage.Iterator, key []byte, meta MVCCMetadata) (more bool, err error)) error {
	iter, err := engine.NewIterator()
	if err != nil {
		return err
	}
	defer iter.Close()

	if len(start) == 0 {
		start = []byte{0} // node-local keys sort before this; see package keys
	}
	for ok := iter.Seek(EncodeMeta(start)); ok; {
		at, versioned, err := Decode(iter.Key())
		if err != nil {
			return err
		}
		if versioned {
			ok = iter.Next()
			continue
		}
		if end != nil && bytes.Compare(at.Key, end) >= 0 {
			return nil
		}
		meta, err := DecodeMetadata(iter.Value())
		if err != nil {
			return err
		}
		if more, err := fn(iter, at.Key, meta); err != nil || !more {
			return err
		}
		ok = iter.Seek(EncodeMeta(append(at.Key, 0)))
	}
	return nil
}
