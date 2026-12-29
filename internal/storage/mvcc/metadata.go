package mvcc

import (
	"encoding/json"
	"fmt"

	"github.com/duchm1606/ducklingdb/internal/util/hlc"
)

// TxnID is a transaction identifier. 16 bytes mirrors a UUID but avoids an
// external dependency; callers can populate it from any source of uniqueness
// (real UUIDs, monotonic counters, etc.).
type TxnID [16]byte

// IsZero reports whether t is the zero TxnID.
func (t TxnID) IsZero() bool {
	for _, b := range t {
		if b != 0 {
			return false
		}
	}
	return true
}

// TxnMeta is what an intent records about the transaction that wrote it: enough
// for whoever runs into the intent to decide what to do about its owner without
// having to find that owner first.
type TxnMeta struct {
	ID       TxnID `json:"id"`
	Priority int32 `json:"pri,omitempty"`
	// ActiveSince is when the transaction began writing. Until it has a record
	// with a heartbeat, this is the only evidence of how old it is.
	ActiveSince hlc.Timestamp `json:"since,omitzero"`
	// Seq orders the writes of one transaction, so that a delayed duplicate of
	// an earlier write cannot overwrite a later one.
	Seq int32 `json:"seq,omitempty"`
}

// MVCCMetadata is the per-key index entry. It lives at the unversioned key
// (`EncodeMeta(rawKey)`) in the LSM engine and points at the newest version
// of that key plus any outstanding write intent.
//
// Invariants:
//   - Timestamp is that of the newest version, committed or not.
//   - When Txn is non-nil, that version is an uncommitted write intent belonging
//     to that transaction, and every older version is committed.
//   - Deleted is true iff the newest version is a tombstone.
type MVCCMetadata struct {
	Timestamp   hlc.Timestamp `json:"ts"`
	Deleted     bool          `json:"del,omitempty"`
	Txn         *TxnMeta      `json:"txn,omitempty"`
	KeyBytes    int64         `json:"kb,omitempty"`
	ValBytes    int64         `json:"vb,omitempty"`
	InlineValue []byte        `json:"inline,omitempty"`
}

// IsInline reports whether m holds an inline (unversioned) value.
func (m *MVCCMetadata) IsInline() bool {
	return m.InlineValue != nil
}

// HasIntent reports whether m describes an outstanding write intent.
func (m *MVCCMetadata) HasIntent() bool {
	return m.Txn != nil && !m.Txn.ID.IsZero()
}

// Encode serializes m to bytes suitable for storing as a value in the engine.
func (m *MVCCMetadata) Encode() ([]byte, error) {
	b, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("mvcc metadata marshal: %w", err)
	}
	return b, nil
}

// intentOf reports whether m carries an intent written by txn.
func (m *MVCCMetadata) intentOf(txn *TxnID) bool {
	return txn != nil && m.HasIntent() && m.Txn.ID == *txn
}

// DecodeMetadata parses bytes previously produced by Encode.
func DecodeMetadata(data []byte) (MVCCMetadata, error) {
	var m MVCCMetadata
	if err := json.Unmarshal(data, &m); err != nil {
		return MVCCMetadata{}, fmt.Errorf("mvcc metadata unmarshal: %w", err)
	}
	return m, nil
}
