package kvserver

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/kv/kvserver/concurrency"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/raft"
	"github.com/duchm1606/ducklingdb/internal/storage"
	"google.golang.org/protobuf/proto"
)

// ErrRangeChanged means that a change to a range was not made, because somebody else was
// faster to make one.
var ErrRangeChanged = errors.New("the range has changed in the meantime")

// descriptorKey is where a replica keeps the descriptor of its range, in the engine and
// among the latches.
func descriptorKey(rangeID int64) []byte {
	return append(keys.LocalRange(rangeID), "descriptor"...)
}

func raftPrefix(rangeID int64) []byte { return append(keys.LocalRange(rangeID), "raft/"...) }

// replicaIDKey is where a store keeps the ID of its replica of a range. It stays when the
// replica is removed; see Store.Remove.
func replicaIDKey(rangeID int64) []byte { return append(keys.LocalRange(rangeID), "id"...) }

// loadReplicaID returns the ID of the last replica that the engine had of a range, or 0 if
// there was none.
func loadReplicaID(eng storage.Engine, rangeID int64) (uint64, error) {
	data, err := eng.Get(replicaIDKey(rangeID))
	if errors.Is(err, storage.ErrKeyNotFound) {
		return 0, nil
	}
	if err == nil && len(data) != 8 {
		err = fmt.Errorf("the ID of the replica of range %d is damaged", rangeID)
	}
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(data), nil
}

// loadDescriptor returns nil if there is no replica of the range in the engine.
func loadDescriptor(eng storage.Engine, rangeID int64) (*pb.RangeDescriptor, error) {
	data, err := eng.Get(descriptorKey(rangeID))
	if errors.Is(err, storage.ErrKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	desc := &pb.RangeDescriptor{}
	return desc, proto.Unmarshal(data, desc)
}

func stageDescriptor(b storage.Batch, desc *pb.RangeDescriptor) error {
	data, err := proto.Marshal(desc)
	if err != nil {
		return err
	}
	b.Put(descriptorKey(desc.RangeId), data)
	return nil
}

// stageReplica records which replica of the range this is, and what the range is.
func stageReplica(b storage.Batch, desc *pb.RangeDescriptor, node int32) error {
	b.Put(replicaIDKey(desc.RangeId), binary.BigEndian.AppendUint64(nil, desc.Replica(node).GetReplicaId()))
	return stageDescriptor(b, desc)
}

// stageNewRange creates the replica that a node has of a new range. What the range contains
// is whatever the engine has for its keys, which must be the same on all members.
func stageNewRange(b storage.Batch, desc *pb.RangeDescriptor, node int32) error {
	return errors.Join(stageReplica(b, desc, node), raft.StageNewGroup(b, raftPrefix(desc.RangeId)))
}

// stageChange carries out a change on the state of a range with descriptor cur. ok is
// false if the change was meant for another one.
//
// A replica that has been removed does not follow the range any further. All it is still
// good for is to help the others find out about the removal; see Store.Remove.
func (r *Replica) stageChange(b storage.Batch, cur *pb.RangeDescriptor, change *pb.DescriptorChange) (ok bool, _ error) {
	node := r.store.NodeID
	if change.Range.Generation != cur.Generation+1 || cur.Replica(node) == nil {
		return false, nil
	}
	if err := stageDescriptor(b, change.Range); err != nil {
		return false, err
	}
	if change.SplitOff != nil {
		return true, stageNewRange(b, change.SplitOff, node)
	}
	return true, nil
}

// Split divides the range at key. A new range with the given ID gets the keys from there
// on. Only the leader can do this.
//
// All replicas make the same cut when they apply the command, so each has a replica of
// the new range right away, without anything being copied.
func (r *Replica) Split(ctx context.Context, key []byte, newRangeID int64) error {
	return r.changeDescriptor(ctx, func(left *pb.RangeDescriptor) (splitOff *pb.RangeDescriptor, _ error) {
		if !left.Span().Contains(key) || bytes.Equal(key, left.StartKey) || bytes.Compare(key, keys.MinUser) < 0 {
			return nil, fmt.Errorf("range %d cannot be split at %q", left.RangeId, key)
		}
		right := proto.CloneOf(left)
		right.RangeId = newRangeID
		left.EndKey, right.StartKey = key, key
		return right, nil
	})
}

// changeDescriptor replaces the descriptor by what the function makes of it. The function
// also returns the descriptor of a new range if there is to be one. When changeDescriptor
// returns nil, the change has been applied here, and otherwise it may still take effect
// later.
//
// Every request holds a read latch on the descriptor. So the change waits for those that
// have begun, and the others wait to see what comes out of it. This way all that a range
// has answered was answered before it lost any keys, and the new range knows from the
// clocks alone what reads it has to respect; see Store.HandleRaftMessages.
//
// It also means that changes are made one after the other, each when the one before has
// been applied. raft.RawNode.SetMembers depends on that.
func (r *Replica) changeDescriptor(ctx context.Context,
	change func(next *pb.RangeDescriptor) (splitOff *pb.RangeDescriptor, _ error)) error {
	l, err := r.lead(ctx)
	if err != nil {
		return err
	}
	waitCtx, cancel := mergeCancel(ctx, l.ctx)
	defer cancel()
	guard, err := l.latches.Acquire(waitCtx, []concurrency.Access{{Span: keys.Point(descriptorKey(r.rangeID)), Write: true}})
	if err != nil {
		return err
	}
	next := proto.CloneOf(r.Descriptor())
	next.Generation++
	splitOff, err := change(next)
	if err != nil {
		guard.Release()
		return err
	}
	cmd := &pb.Command{Now: pb.FromHLC(r.store.Clock.Now()), Change: &pb.DescriptorChange{Range: next, SplitOff: splitOff}}
	out := r.propose(ctx, l, cmd, func(resp *pb.BatchResponse, err error) outcome {
		guard.Release()
		return outcome{resp: resp, err: err}
	})
	if out.err == nil && out.resp.Error != nil {
		return ErrRangeChanged
	}
	return out.err
}

// LeaderTerm returns the term in which this replica leads the range, or 0 if it does not.
func (r *Replica) LeaderTerm() uint64 {
	if l := r.leading.Load(); l != nil {
		return l.term
	}
	return 0
}

// Written returns how many bytes of commands this replica has applied since it started.
func (r *Replica) Written() int64 { return r.written.Load() }

// SplitKey returns a key that divides the range into halves if it is larger than maxBytes,
// and nil if it is not, or if it cannot be divided. It reads the entire range.
func (r *Replica) SplitKey(maxBytes int64) ([]byte, error) {
	it, err := r.store.Engine.NewIterator()
	if err != nil {
		return nil, err
	}
	defer it.Close()
	span := r.Descriptor().Span()
	var total int64
	for key, value := range engineEntries(it, span) {
		total += int64(len(key) + len(value))
	}
	if total <= maxBytes {
		return nil, nil
	}
	// Take the first key that begins in the second half. If there is none, because the
	// last key is that large, take the last one.
	var best []byte
	var size int64
	for encoded, value := range engineEntries(it, span) {
		if key, _, ok := keys.Unescape(encoded); ok && !bytes.Equal(key, best) &&
			bytes.Compare(key, span.Start) > 0 && bytes.Compare(key, keys.MinUser) >= 0 {
			best = key
			if size >= total/2 {
				break
			}
		}
		size += int64(len(encoded) + len(value))
	}
	return best, nil
}
