package placement

import (
	"context"
	"fmt"
	"strconv"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/kv/txncoord"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"google.golang.org/protobuf/proto"
)

// Ranges returns the descriptors of all ranges, in the order of their keys.
func Ranges(ctx context.Context, db *txncoord.DB) (out []*pb.RangeDescriptor, _ error) {
	err := db.Run(ctx, pb.Isolation_SERIALIZABLE, func(ctx context.Context, t *txncoord.Txn) (err error) {
		out, err = readIndex(ctx, t, nil, 0)
		return err
	})
	return out, err
}

// find returns the range that holds key according to the index, or nil if it has none.
func (m *Manager) find(ctx context.Context, key []byte) (desc *pb.RangeDescriptor, _ error) {
	err := m.DB.Run(ctx, pb.Isolation_SERIALIZABLE, func(ctx context.Context, t *txncoord.Txn) error {
		found, err := readIndex(ctx, t, key, 1)
		if desc = nil; len(found) > 0 && found[0].Span().Contains(key) {
			desc = found[0]
		}
		return err
	})
	return desc, err
}

// readIndex returns up to limit entries, or all if that is 0, beginning with the range that
// holds from.
func readIndex(ctx context.Context, t *txncoord.Txn, from []byte, limit int64) ([]*pb.RangeDescriptor, error) {
	span := keys.RangeIndexAfter(from)
	rows, err := t.Scan(ctx, span.Start, span.End, limit)
	if err != nil {
		return nil, err
	}
	out := make([]*pb.RangeDescriptor, len(rows))
	for i, row := range rows {
		out[i] = &pb.RangeDescriptor{}
		if err := proto.Unmarshal(row.Value.RawBytes, out[i]); err != nil {
			return nil, fmt.Errorf("the entry %q in the index of ranges is damaged: %w", row.Key, err)
		}
	}
	return out, nil
}

// publish enters descriptors into the index, unless there are newer ones.
//
// An entry is found by the end of its range. After a split the old range has a new end,
// and the entry it had becomes that of the new range. To not leave a gap between the two,
// the new range waits for the one before it: done is false if that is still missing.
func (m *Manager) publish(ctx context.Context, descs ...*pb.RangeDescriptor) (done bool, _ error) {
	err := m.DB.Run(ctx, pb.Isolation_SERIALIZABLE, func(ctx context.Context, t *txncoord.Txn) error {
		done = true
		for _, desc := range descs {
			ok, err := publish(ctx, t, desc)
			if err != nil {
				return err
			}
			done = done && ok
		}
		return nil
	})
	return done && err == nil, err
}

func publish(ctx context.Context, t *txncoord.Txn, desc *pb.RangeDescriptor) (done bool, _ error) {
	if len(desc.StartKey) > 0 {
		if before, err := t.Get(ctx, keys.RangeIndex(desc.StartKey)); err != nil || before == nil {
			return false, err
		}
	}
	key := keys.RangeIndex(desc.EndKey)
	if old, err := t.Get(ctx, key); err != nil {
		return false, err
	} else if old != nil {
		have := &pb.RangeDescriptor{}
		if err := proto.Unmarshal(old, have); err != nil {
			return false, err
		}
		if have.Generation >= desc.Generation {
			return true, nil
		}
	}
	data, err := proto.Marshal(desc)
	if err != nil {
		return false, err
	}
	return true, t.Put(ctx, key, data)
}

// NextID returns an ID that nobody else has got from the same counter, which is one of
// those in package keys. The first range and the first node have ID 1 without asking.
func NextID(ctx context.Context, db *txncoord.DB, counter string) (id int64, _ error) {
	err := db.Run(ctx, pb.Isolation_SERIALIZABLE, func(ctx context.Context, t *txncoord.Txn) error {
		id = 1
		last, err := t.Get(ctx, []byte(counter))
		if err != nil {
			return err
		}
		if last != nil {
			if id, err = strconv.ParseInt(string(last), 10, 64); err != nil {
				return err
			}
		}
		id++
		return t.Put(ctx, []byte(counter), strconv.AppendInt(nil, id, 10))
	})
	return id, err
}
