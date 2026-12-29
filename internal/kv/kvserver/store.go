// Package kvserver keeps replicas of ranges: consecutive pieces of the keyspace, each of
// which is replicated by a Raft group of its own.
//
// A Store holds all the replicas of a node. One replica of each range leads it, and is
// the only one to serve requests; see Replica.Send. When a range grows too large, it is
// split; see Replica.Split.
package kvserver

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"log"
	"sync"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/raft"
	"github.com/duchm1606/ducklingdb/internal/storage"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
)

// Transport reaches the stores of other nodes.
type Transport interface {
	// Send delivers messages to HandleRaftMessages. It must not block, and may drop them.
	Send(node int32, msgs []*pb.RaftMessage)
	// SendSnapshot has a snapshot installed by InstallSnapshot, and returns its error.
	SendSnapshot(ctx context.Context, node int32, chunks iter.Seq2[*pb.SnapshotChunk, error]) error
}

// Sender delivers a batch to the ranges that hold its keys.
type Sender interface {
	Batch(ctx context.Context, req *pb.BatchRequest) (*pb.BatchResponse, error)
}

type StoreConfig struct {
	NodeID    int32
	Engine    storage.Engine
	Clock     *hlc.Clock
	Transport Transport
	// Sender is how a range asks others about their transactions.
	Sender Sender
	// LogRetention is the size of the applied entries that a replica keeps for others that
	// have fallen behind. They get a snapshot if that is not enough. 0 stands for 1 MiB.
	LogRetention int
}

// Store holds the replicas of one node.
type Store struct {
	StoreConfig
	snapshots chan struct{} // limits how many are sent at the same time

	mu       sync.RWMutex
	replicas map[int64]*Replica // by range
	running  bool               // between Start and Stop
}

func NewStore(cfg StoreConfig) *Store {
	if cfg.LogRetention == 0 {
		cfg.LogRetention = 1 << 20
	}
	return &Store{
		StoreConfig: cfg,
		snapshots:   make(chan struct{}, 2),
		replicas:    make(map[int64]*Replica),
	}
}

// firstRange is the ID of the range that holds all keys at first, and those of the
// system forever.
const firstRange = 1

// Bootstrap adds to b what makes a node a founding member of the first range. All of them
// have to do so with the same list of nodes, before Start.
func Bootstrap(b storage.Batch, self int32, nodes ...int32) error {
	desc := &pb.RangeDescriptor{RangeId: firstRange, Generation: 1, NextReplicaId: 1}
	for _, node := range nodes {
		desc.Replicas = append(desc.Replicas, &pb.ReplicaDescriptor{NodeId: node, ReplicaId: desc.NextReplicaId})
		desc.NextReplicaId++
	}
	return stageNewRange(b, desc, self)
}

// storedRanges returns the descriptors of all ranges with a replica in the engine.
func (s *Store) storedRanges() ([]*pb.RangeDescriptor, error) {
	it, err := s.Engine.NewIterator()
	if err != nil {
		return nil, err
	}
	defer it.Close()
	var out []*pb.RangeDescriptor
	for id := int64(0); it.Seek(keys.LocalRange(id)); id++ {
		var ok bool
		if id, ok = keys.LocalRangeID(it.Key()); !ok {
			break
		}
		desc, err := loadDescriptor(s.Engine, id)
		if err != nil {
			return nil, err
		}
		if desc != nil {
			out = append(out, desc)
		}
	}
	return out, nil
}

// Start brings up all replicas that the engine has.
func (s *Store) Start() error {
	stored, err := s.storedRanges()
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, desc := range stored {
		id, err := loadReplicaID(s.Engine, desc.RangeId)
		if err != nil {
			return err
		}
		r, err := newReplica(s, desc, id)
		if err != nil {
			return fmt.Errorf("range %d: %w", desc.RangeId, err)
		}
		s.replicas[desc.RangeId] = r
	}
	s.running = true
	for _, r := range s.replicas {
		r.start(nil)
	}
	return nil
}

// Stop shuts down all replicas and waits for them, after which the engine may be closed.
func (s *Store) Stop() {
	s.mu.Lock()
	s.running = false
	s.mu.Unlock()
	replicas := s.Replicas()
	for _, r := range replicas {
		r.signalStop()
	}
	for _, r := range replicas {
		r.stopped.Wait()
	}
}

// Replicas returns the replicas of all ranges, in no particular order.
func (s *Store) Replicas() []*Replica {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*Replica, 0, len(s.replicas))
	for _, r := range s.replicas {
		out = append(out, r)
	}
	return out
}

// Load says how much this store has to do.
func (s *Store) Load() *pb.StoreCapacity {
	out := &pb.StoreCapacity{}
	for _, r := range s.Replicas() {
		out.Ranges++
		if r.LeaderTerm() != 0 {
			out.Leads++
		}
	}
	return out
}

// Replica returns the replica of a range, or nil if there is none.
func (s *Store) Replica(rangeID int64) *Replica {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.replicas[rangeID]
}

// Send has a batch executed by the range named in its header. The response says so if
// that is not led by this node, or does not hold the keys.
//
// An error means that the outcome is not known. Writes may still take effect later.
func (s *Store) Send(ctx context.Context, req *pb.BatchRequest) (*pb.BatchResponse, error) {
	r := s.Replica(req.Header.GetRangeId())
	if r == nil {
		return s.misrouted(req, 0), nil
	}
	resp, err := r.Send(ctx, req)
	switch {
	case errors.Is(err, ErrNotLeader):
		return s.misrouted(req, r.leaderNode.Load()), nil
	case resp.GetError().GetKeyNotInRange() != nil:
		return s.misrouted(req, s.NodeID), nil
	}
	return resp, err
}

// misrouted tells the sender of req all that this store knows about where to go.
func (s *Store) misrouted(req *pb.BatchRequest, leader int32) *pb.BatchResponse {
	out := &pb.Misrouted{LeaderNodeId: leader}
	for _, r := range s.Replicas() {
		desc := r.Descriptor()
		if desc.RangeId == req.Header.GetRangeId() || holdsAny(desc, req) {
			out.Ranges = append(out.Ranges, desc)
		}
	}
	return &pb.BatchResponse{Misrouted: out}
}

func holdsAny(desc *pb.RangeDescriptor, req *pb.BatchRequest) bool {
	for _, ru := range req.Requests {
		if span := ru.Span(req.Header.GetTxn()); desc.Span().Overlaps(span) {
			return true
		}
	}
	return false
}

// HandleRaftMessages takes messages from other stores.
//
// They carry the sender's clock, and this store's clock moves past it. A new leader
// depends on that. Its predecessor could only answer reads with the consent of a quorum,
// and only received the votes of a quorum itself; so some voter took part in both. Hence
// its clock is ahead of every timestamp that was read, and of every one that was written,
// under any earlier leader. The same goes for a range that was split off: its members
// have all been told of the split by a leader of the old range, or by one of their own.
// And if more than one change of members lies between the two leaders, so that the quorums
// need not have a voter in common, the new leader has been told of the last one in turn.
func (s *Store) HandleRaftMessages(msgs []*pb.RaftMessage) {
	for _, m := range msgs {
		if m.ToNode != s.NodeID {
			continue // to a node that used to have this address
		}
		s.Clock.Update(pb.ToHLC(m.Clock))
		s.mu.RLock()
		r, running := s.replicas[m.RangeId], s.running
		s.mu.RUnlock()
		switch {
		case !running:
		case r == nil:
			s.askForSnapshot(m)
		case r.id == m.To:
			r.step(m)
		}
	}
}

// askForSnapshot answers a leader on behalf of a replica that does not exist yet. What
// it says is what one with an empty log would say. The leader then finds out that it has
// to send a snapshot, with which the replica comes into being.
func (s *Store) askForSnapshot(m *pb.RaftMessage) {
	if last, err := loadReplicaID(s.Engine, m.RangeId); err != nil || last >= m.To {
		return // it did exist
	}
	answer := raft.Message{From: m.To, To: m.From, Term: m.Term}
	switch raft.MessageType(m.Type) {
	case raft.MsgHeartbeat:
		answer.Type = raft.MsgHeartbeatResp
	case raft.MsgApp:
		answer.Type, answer.Reject, answer.Index = raft.MsgAppResp, true, m.Index
	default:
		return
	}
	s.send(m.FromNode, m.RangeId, []raft.Message{answer})
}

func (s *Store) send(node int32, rangeID int64, msgs []raft.Message) {
	out := make([]*pb.RaftMessage, len(msgs))
	now := pb.FromHLC(s.Clock.Now())
	for i, m := range msgs {
		out[i] = raftMessageToProto(m)
		out[i].RangeId, out[i].FromNode, out[i].ToNode, out[i].Clock = rangeID, s.NodeID, node, now
	}
	s.Transport.Send(node, out)
}

// InstallSnapshot replaces this store's replica of a range with what the range's leader
// sends, or creates it.
func (s *Store) InstallSnapshot(ctx context.Context, chunks iter.Seq2[*pb.SnapshotChunk, error]) error {
	var in *incomingSnapshot
	var target *Replica
	for c, err := range chunks {
		if err != nil {
			return err
		}
		if in == nil {
			if c.Message == nil || c.Range == nil {
				return errors.New("kvserver: a snapshot begins without saying what it is")
			}
			s.Clock.Update(pb.ToHLC(c.Message.Clock))
			in = &incomingSnapshot{msg: c.Message, desc: c.Range, done: make(chan error, 1)}
			// Find out before all the rest is sent whether there is any use in it.
			if target, err = s.snapshotTarget(in.desc); err != nil {
				return err
			}
		}
		in.entries = append(in.entries, c.Entries...)
	}
	if in == nil {
		return errors.New("kvserver: a snapshot without content")
	}
	if target == nil {
		var err error
		if target, err = s.createFromSnapshot(in); err != nil {
			return err
		}
	} else if err := target.offerSnapshot(ctx, in); err != nil {
		return err
	}
	select {
	case err := <-in.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-target.ctx.Done():
		return errStopped
	}
}

// snapshotTarget returns the replica that a snapshot of the range is for, or nil if it
// can be created. That is not so while another replica holds some of the keys. In that
// case it is behind, and has not yet learned that the range was split off from its own, or
// that it was removed.
func (s *Store) snapshotTarget(desc *pb.RangeDescriptor) (*Replica, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshotTargetLocked(desc)
}

func (s *Store) snapshotTargetLocked(desc *pb.RangeDescriptor) (*Replica, error) {
	if !s.running {
		return nil, errStopped
	}
	id := desc.Replica(s.NodeID).GetReplicaId()
	if r := s.replicas[desc.RangeId]; r != nil && r.id == id {
		return r, nil
	}
	if last, err := loadReplicaID(s.Engine, desc.RangeId); err != nil {
		return nil, err
	} else if last >= id {
		return nil, fmt.Errorf("kvserver: replica %d of range %d no longer exists on node %d", id, desc.RangeId, s.NodeID)
	}
	for _, r := range s.replicas {
		if have := r.Descriptor(); have.Span().Overlaps(desc.Span()) {
			return nil, fmt.Errorf("kvserver: node %d still has keys of range %d in range %d", s.NodeID, desc.RangeId, have.RangeId)
		}
	}
	return nil, nil
}

func (s *Store) createFromSnapshot(in *incomingSnapshot) (*Replica, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.snapshotTargetLocked(in.desc)
	if err != nil {
		return nil, err
	}
	if r != nil {
		return nil, fmt.Errorf("kvserver: range %d has just been created on node %d", in.desc.RangeId, s.NodeID)
	}
	if r, err = newReplica(s, in.desc, in.desc.Replica(s.NodeID).ReplicaId); err != nil {
		return nil, err
	}
	s.replicas[in.desc.RangeId] = r
	r.start(in)
	return r, nil
}

// finishSplit is called by a replica when the split of its range has been applied and
// written to the engine. From here on the store has two ranges.
func (s *Store) finishSplit(r *Replica, left, right *pb.RangeDescriptor) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r.desc.Store(left)
	if !s.running {
		return nil
	}
	created, err := newReplica(s, right, right.Replica(s.NodeID).ReplicaId)
	if err != nil {
		return err
	}
	for _, m := range right.Replicas {
		created.noSnapshotTill[m.ReplicaId] = time.Now().Add(snapshotDelay)
	}
	if r.leading.Load() != nil {
		// Someone has to lead the new range, and this node is known to work. Give the others
		// a moment to learn about it.
		created.rn.CampaignSoon(2)
	}
	s.replicas[right.RangeId] = created
	created.start(nil)
	log.Printf("node %d: range %d was split at %q into itself and range %d", s.NodeID, left.RangeId, right.StartKey, right.RangeId)
	return nil
}
