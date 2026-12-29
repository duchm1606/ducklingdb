package kvserver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/duchm1606/ducklingdb/internal/keys"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/raft"
)

// ErrNotReady means that a replica does not have all the data yet, or cannot be reached.
var ErrNotReady = errors.New("the replica does not keep up with the leader")

// raftMembers returns the members of a range's Raft group.
func raftMembers(desc *pb.RangeDescriptor) (m raft.Members) {
	for _, d := range desc.Replicas {
		if d.Learner {
			m.Learners = append(m.Learners, d.ReplicaId)
		} else {
			m.Voters = append(m.Voters, d.ReplicaId)
		}
	}
	return m
}

// AddLearner gives the range a replica on another node. It gets a snapshot of the data,
// but does not count for a quorum until it is promoted. Only the leader can do this, and
// everything else in this file.
func (r *Replica) AddLearner(ctx context.Context, node int32) error {
	return r.changeDescriptor(ctx, func(next *pb.RangeDescriptor) (*pb.RangeDescriptor, error) {
		if next.Replica(node) != nil {
			return nil, fmt.Errorf("range %d already has a replica on node %d", r.rangeID, node)
		}
		next.Replicas = append(next.Replicas, &pb.ReplicaDescriptor{NodeId: node, ReplicaId: next.NextReplicaId, Learner: true})
		next.NextReplicaId++
		return nil, nil
	})
}

// Promote makes the learner on a node a voter. It returns ErrNotReady if it is too early.
func (r *Replica) Promote(ctx context.Context, node int32) error {
	m := r.Descriptor().Replica(node)
	if m == nil || !m.Learner {
		return fmt.Errorf("range %d has no learner on node %d", r.rangeID, node)
	}
	ready := false
	if err := r.inLoop(ctx, func() { ready = r.rn.KeepsUp(m.ReplicaId) }); err != nil {
		return err
	}
	if !ready {
		return ErrNotReady
	}
	return r.changeDescriptor(ctx, func(next *pb.RangeDescriptor) (*pb.RangeDescriptor, error) {
		m := next.Replica(node)
		if m == nil {
			return nil, ErrRangeChanged
		}
		m.Learner = false
		return nil, nil
	})
}

// RemoveReplica takes the replica on another node out of the range. It is up to that
// node to find out, and to delete it; see Store.Remove.
func (r *Replica) RemoveReplica(ctx context.Context, node int32) error {
	if node == r.store.NodeID {
		return errors.New("the leader cannot remove its own replica")
	}
	return r.changeDescriptor(ctx, func(next *pb.RangeDescriptor) (*pb.RangeDescriptor, error) {
		if next.Replica(node) == nil {
			return nil, fmt.Errorf("range %d has no replica on node %d", r.rangeID, node)
		}
		next.Replicas = slices.DeleteFunc(next.Replicas, func(m *pb.ReplicaDescriptor) bool { return m.NodeId == node })
		return nil, nil
	})
}

// TransferLeadership asks the replica on another node to take over. It does not wait for
// that to happen. It returns ErrNotReady if the replica is not in a state to do so.
func (r *Replica) TransferLeadership(ctx context.Context, node int32) error {
	m := r.Descriptor().Replica(node)
	if m == nil {
		return fmt.Errorf("range %d has no replica on node %d", r.rangeID, node)
	}
	ok := false
	if err := r.inLoop(ctx, func() { ok = r.rn.TransferLeader(m.ReplicaId) }); err != nil {
		return err
	}
	if !ok {
		return ErrNotReady
	}
	return nil
}

// inLoop has the Ready loop call f, and waits for it.
func (r *Replica) inLoop(ctx context.Context, f func()) error {
	done := make(chan struct{})
	select {
	case r.callc <- func() { f(); close(done) }:
	case <-ctx.Done():
		return ctx.Err()
	case <-r.ctx.Done():
		return errStopped
	}
	select {
	case <-done:
		return nil
	case <-r.ctx.Done():
		return errStopped
	}
}

// Remove deletes a replica with all its data. The range must have removed it before, and
// the members that are left must have gone over to do without it. That is not so as soon
// as the replica itself learns of its removal: they may still need its vote to complete
// that. But it is so when the leader of the new members has made them known.
//
// What stays is the ID, so that a snapshot which was held up on its way cannot bring the
// replica back. It would not remember what it has promised to others.
func (s *Store) Remove(r *Replica) error {
	r.signalStop()
	r.stopped.Wait()
	it, err := s.Engine.NewIterator()
	if err != nil {
		return err
	}
	defer it.Close()
	b := s.Engine.NewBatch()
	for key := range engineEntries(it, r.Descriptor().Span()) {
		b.Delete(key)
	}
	local, id := keys.LocalRange(r.rangeID), replicaIDKey(r.rangeID)
	for ok := it.Seek(local); ok && bytes.HasPrefix(it.Key(), local); ok = it.Next() {
		if !bytes.Equal(it.Key(), id) {
			b.Delete(it.Key())
		}
	}
	if err := b.Commit(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.replicas, r.rangeID)
	return nil
}
