package proto

import (
	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/storage/mvcc"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
)

// ToHLC converts a proto Timestamp to an hlc.Timestamp.
func ToHLC(ts *Timestamp) hlc.Timestamp {
	if ts == nil {
		return hlc.Timestamp{}
	}
	return hlc.Timestamp{WallTime: ts.WallTime, Logical: ts.Logical}
}

// FromHLC converts an hlc.Timestamp to a proto Timestamp.
func FromHLC(ts hlc.Timestamp) *Timestamp {
	return &Timestamp{WallTime: ts.WallTime, Logical: ts.Logical}
}

// ToTxnID converts a proto bytes field to an mvcc.TxnID.
func ToTxnID(b []byte) mvcc.TxnID {
	var id mvcc.TxnID
	copy(id[:], b)
	return id
}

// FromTxnID converts an mvcc.TxnID to bytes for proto serialization.
func FromTxnID(id mvcc.TxnID) []byte {
	b := make([]byte, len(id))
	copy(b, id[:])
	return b
}

// Span returns the keys that the range holds.
func (d *RangeDescriptor) Span() keys.Span {
	return keys.Span{Start: d.GetStartKey(), End: d.GetEndKey()}
}

// Replica returns the range's replica on a node, or nil if there is none.
func (d *RangeDescriptor) Replica(node int32) *ReplicaDescriptor {
	for _, r := range d.GetReplicas() {
		if r.NodeId == node {
			return r
		}
	}
	return nil
}

// Span returns the keys that decide which ranges a request is for: those it is about, or
// the one to which the record it is about belongs. txn is the transaction in the header
// of the batch.
func (r *RequestUnion) Span(txn *TxnMeta) keys.Span {
	switch v := r.Value.(type) {
	case *RequestUnion_Get:
		return keys.Point(v.Get.Key)
	case *RequestUnion_Put:
		return keys.Point(v.Put.Key)
	case *RequestUnion_Delete:
		return keys.Point(v.Delete.Key)
	case *RequestUnion_Scan:
		return keys.Span{Start: v.Scan.StartKey, End: v.Scan.EndKey}
	case *RequestUnion_Refresh:
		return keys.Span{Start: v.Refresh.StartKey, End: v.Refresh.EndKey}
	case *RequestUnion_ResolveIntent:
		return keys.Point(v.ResolveIntent.Key)
	case *RequestUnion_PushTxn:
		return keys.Point(v.PushTxn.GetIntent().GetTxnAnchor())
	default:
		return keys.Point(txn.GetAnchor())
	}
}
