// Package keys defines how the engine's keyspace is divided between state that
// is replicated through Raft and state that belongs to one node.
//
// The distinction decides what a snapshot carries. Anything outside the local
// namespace is part of the replicated state machine: a snapshot copies it to
// the receiver and erases whatever the receiver had. A node's identity, its
// liveness record and its Raft log must therefore live under Local, or
// installing a snapshot would overwrite them with the sender's.
package keys

import "bytes"

// Replicated state is stored under MVCC encodings of non-empty keys. Those that begin
// with 0x00 are encoded as 0x00 0xff…, so none can be taken for a local key.
var localPrefix = []byte("\x00local/")

// Local returns the engine key for a piece of node-local, unreplicated state.
func Local(name string) []byte {
	return append(bytes.Clone(localPrefix), name...)
}

// IsLocal reports whether key belongs to this node alone.
func IsLocal(key []byte) bool {
	return bytes.HasPrefix(key, localPrefix)
}

// TxnRecord returns the key of the record that decides the transaction's fate.
func TxnRecord(txnID []byte) []byte {
	return append([]byte("\x00txn-"), txnID...)
}
