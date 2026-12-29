// Package keys defines what the engine's keyspace is divided into:
//
//	0x00 "local/" …                          state of this node alone
//	0x00 "txn/" <escaped key> <txn ID>       records of transactions
//	<escaped key> …                          versions of keys, see package mvcc
//
// Local state is a node's identity and what it knows as a member of Raft groups. All
// else is replicated and belongs to the range that holds the key. So a range occupies
// two spans of the engine; see Engine.
//
// Keys that begin with 0x00 are reserved for the system: definitions of tables, the
// index of ranges, and counters. Escaped, they begin with 0x00 0xff, which keeps them
// apart from the first two groups.
package keys

import (
	"bytes"
	"encoding/binary"
)

const (
	localPrefix     = "\x00local/"
	localRangeStart = localPrefix + "range/"
	txnPrefix       = "\x00txn/"

	rangeIndexPrefix = "\x00range/"
	// LastRangeID and LastNodeID hold the last ID given away.
	LastRangeID = "\x00last-range-id"
	LastNodeID  = "\x00last-node-id"
)

// MinUser is the first key that is not reserved for the system. The system's keys are
// never split off the first range, which nodes can find without looking anything up.
var MinUser = []byte{0x01}

// Local returns the engine key for a piece of node-local, unreplicated state.
func Local(name string) []byte { return []byte(localPrefix + name) }

// LocalRange returns the prefix of the engine keys with the state that this node keeps
// about its replica of a range. They are sorted by range ID.
func LocalRange(rangeID int64) []byte {
	return binary.BigEndian.AppendUint64([]byte(localRangeStart), uint64(rangeID))
}

// LocalRangeID returns the ID of the range that key belongs to, or false if key does
// not start with the prefix that LocalRange returns for one.
func LocalRangeID(key []byte) (rangeID int64, ok bool) {
	rest, ok := bytes.CutPrefix(key, []byte(localRangeStart))
	if !ok || len(rest) < 8 {
		return 0, false
	}
	return int64(binary.BigEndian.Uint64(rest)), true
}

// Escape encodes key so that no encoded key is a prefix of another, and that they sort
// like the originals even when something is appended to them.
//
// Every 0x00 becomes 0x00 0xff, and 0x00 0x01 marks the end. Where one key ends and
// another goes on, the mark sorts before both 0x00 0xff and any other byte.
func Escape(key []byte) []byte {
	out := make([]byte, 0, len(key)+bytes.Count(key, []byte{0})+2+escapeRoom)
	for _, b := range key {
		out = append(out, b)
		if b == 0 {
			out = append(out, 0xff)
		}
	}
	return append(out, 0, 1)
}

// escapeRoom is spare capacity for what callers append: a timestamp or an ID.
const escapeRoom = 16

// Unescape splits what begins with an escaped key into the key and the rest. It
// returns false if there is no such key.
func Unescape(encoded []byte) (key, rest []byte, ok bool) {
	key = make([]byte, 0, len(encoded))
	for i := 0; i+1 < len(encoded); i++ {
		if encoded[i] != 0 {
			key = append(key, encoded[i])
			continue
		}
		i++
		switch encoded[i] {
		case 0xff:
			key = append(key, 0)
		case 1:
			return key, encoded[i+1:], true
		default:
			return nil, nil, false
		}
	}
	return nil, nil, false
}

// TxnRecord returns the engine key of the record that a transaction has for key.
func TxnRecord(key, txnID []byte) []byte {
	return append(txnRecords(key), txnID...)
}

func txnRecords(key []byte) []byte { return append([]byte(txnPrefix), Escape(key)...) }

// RangeIndex returns the key under which everyone can find the descriptor of the range
// with this end. RangeIndexAfter tells where to look for the range that holds some key.
func RangeIndex(rangeEnd []byte) []byte {
	if len(rangeEnd) == 0 {
		return rangeIndexEnd()
	}
	return append([]byte(rangeIndexPrefix), rangeEnd...)
}

// RangeIndexAfter covers the index from the range that holds key onwards.
func RangeIndexAfter(key []byte) Span {
	return Span{Start: append(append([]byte(rangeIndexPrefix), key...), 0), End: append(rangeIndexEnd(), 0)}
}

// rangeIndexEnd sorts after the entries of all ranges that end somewhere.
func rangeIndexEnd() []byte {
	end := []byte(rangeIndexPrefix)
	end[len(end)-1]++
	return end
}
