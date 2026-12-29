// Package placement looks after the ranges. Whoever leads one enters it into the index
// where routers look it up, splits it when it has grown too large, and sees to it that it
// has enough replicas, on nodes that work, and evenly distributed.
//
// It does everything through the same means as any client, transactions on the index and
// commands to the range. So it does not matter if it stops anywhere, or if two nodes do
// the same work because they both think they lead a range.
package placement

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/kv/kvserver"
	"github.com/duchm1606/ducklingdb/internal/kv/txncoord"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
)

const (
	interval = 100 * time.Millisecond
	// timeout bounds each piece of work, so that a range in trouble does not hold up others.
	timeout = 5 * time.Second
	// orphanAfter is how long a replica has to be without a leader until this node looks up
	// whether it is still needed. An election takes a fraction of that.
	orphanAfter = time.Second
)

type Config struct {
	Store *kvserver.Store
	DB    *txncoord.DB
	// AnnounceFirst makes the descriptor of the first range known to all nodes, if it is not
	// yet. It is how they find the index.
	AnnounceFirst func(*pb.RangeDescriptor)
	// Nodes returns the nodes of the cluster by ID, in a map that the caller may change. If
	// it is nil, the members of all ranges stay as they are.
	Nodes func() map[int32]NodeStatus
	// MaxRangeBytes is the size from which on a range is split. 0 stands for 64 MiB.
	MaxRangeBytes int64
	// Turn is for how long only one node moves replicas for the sake of balance. It should
	// suffice for what it does to become visible in Nodes. 0 stands for 3 s.
	Turn time.Duration
}

// Manager does the work for one node.
type Manager struct {
	Config
	ranges     map[int64]*progress
	leaderless map[int64]time.Time // since when, or since the last look
	lastTurn   int64
}

// progress is what has been done for a range since this node leads it.
type progress struct {
	term      uint64
	published int64 // generation of the descriptor in the index
	measured  int64 // what Written said when the range was found to be small enough, or -1
}

func New(cfg Config) *Manager {
	if cfg.MaxRangeBytes == 0 {
		cfg.MaxRangeBytes = 64 << 20
	}
	if cfg.Turn == 0 {
		cfg.Turn = 3 * time.Second
	}
	return &Manager{Config: cfg, ranges: make(map[int64]*progress), leaderless: make(map[int64]time.Time)}
}

// Run works until ctx ends.
func (m *Manager) Run(ctx context.Context) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		var v *view // of this moment
		var rebalance bool
		if m.Nodes != nil {
			v = &view{self: m.Store.NodeID, nodes: m.Nodes(), ranges: func() ([]*pb.RangeDescriptor, error) {
				ctx, cancel := context.WithTimeout(ctx, timeout)
				defer cancel()
				return Ranges(ctx, m.DB)
			}}
			rebalance = m.takeTurn(time.Now(), v.nodes)
		}
		for _, r := range m.Store.Replicas() {
			err := m.tend(ctx, r, v, rebalance)
			if errors.Is(err, txncoord.ErrClosed) {
				return
			}
			if err != nil && ctx.Err() == nil && !errors.Is(err, kvserver.ErrNotLeader) {
				log.Printf("range %d: %v", r.Descriptor().RangeId, err)
			}
		}
	}
}

// takeTurn reports whether this node may try to improve the balance now. The nodes take
// turns, which they tell by the clock. If all of them moved something to an idle node at
// the same time, it would end up with too much, and they would go on like that forever.
func (m *Manager) takeTurn(now time.Time, nodes map[int32]NodeStatus) bool {
	live := slices.DeleteFunc(slices.Sorted(maps.Keys(nodes)), func(n int32) bool { return !nodes[n].Live })
	turn, into := now.UnixNano()/int64(m.Turn), now.UnixNano()%int64(m.Turn)
	if len(live) < 2 || live[turn%int64(len(live))] != m.Store.NodeID || into > int64(m.Turn)/2 || turn == m.lastTurn {
		return false
	}
	m.lastTurn = turn
	return true
}

// tend does what is due for one range.
func (m *Manager) tend(ctx context.Context, r *kvserver.Replica, v *view, rebalance bool) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	id, term := r.Descriptor().RangeId, r.LeaderTerm()
	if term == 0 {
		delete(m.ranges, id)
		return m.checkOnLeader(ctx, r)
	}
	delete(m.leaderless, id)
	p := m.ranges[id]
	if p == nil || p.term != term {
		p = &progress{term: term, measured: -1}
		m.ranges[id] = p
	}
	if err := m.enter(ctx, r, p); err != nil {
		return err
	}
	if v != nil {
		if changed, err := m.tendMembers(ctx, r, v, rebalance); err != nil {
			return err
		} else if changed {
			return m.enter(ctx, r, p) // others go by it, see view.load
		}
	}
	return m.splitIfLarge(ctx, r, p)
}

// enter sees to it that the range is in the index as it is now.
func (m *Manager) enter(ctx context.Context, r *kvserver.Replica, p *progress) error {
	desc := r.Descriptor()
	if len(desc.StartKey) == 0 {
		m.AnnounceFirst(desc)
	}
	if desc.Generation == p.published {
		return nil
	}
	done, err := m.publish(ctx, desc)
	if err != nil {
		return fmt.Errorf("could not enter it into the index: %w", err)
	}
	if done {
		p.published = desc.Generation
	}
	return nil
}

// tendMembers takes the next step to better members, if there is one. changed says that
// the range has another descriptor.
func (m *Manager) tendMembers(ctx context.Context, r *kvserver.Replica, v *view, rebalance bool) (changed bool, _ error) {
	desc := r.Descriptor()
	s, err := v.repair(desc)
	if err == nil && s.action == nothing && rebalance {
		s, err = v.rebalance(desc)
	}
	if err != nil {
		return false, fmt.Errorf("could not see how the replicas are distributed: %w", err)
	}
	switch s.action {
	case nothing:
		return false, nil
	case add:
		log.Printf("range %d: adding a replica on node %d", desc.RangeId, s.node)
		err = r.AddLearner(ctx, s.node)
	case promote:
		err = r.Promote(ctx, s.node)
	case remove:
		log.Printf("range %d: removing the replica on node %d", desc.RangeId, s.node)
		err = r.RemoveReplica(ctx, s.node)
	case transfer:
		err = r.TransferLeadership(ctx, s.node)
	}
	if errors.Is(err, kvserver.ErrNotReady) {
		return false, nil // there will be another opportunity
	}
	return err == nil && s.action != transfer, err
}

func (m *Manager) splitIfLarge(ctx context.Context, r *kvserver.Replica, p *progress) error {
	// A look at the size means to read everything, so wait until it can have changed much.
	written := r.Written()
	if p.measured >= 0 && written-p.measured < m.MaxRangeBytes/4 {
		return nil
	}
	key, err := r.SplitKey(m.MaxRangeBytes)
	if err != nil {
		return err
	}
	if key == nil {
		p.measured = written
		return nil
	}
	id, err := NextID(ctx, m.DB, keys.LastRangeID)
	if err != nil {
		return fmt.Errorf("could not get an ID for a new range: %w", err)
	}
	if err := r.Split(ctx, key, id); err != nil {
		return fmt.Errorf("could not split it at %q: %w", key, err)
	}
	// Until the new range is in the index, only those find it who ask for the old one.
	if created := m.Store.Replica(id); created != nil {
		_, err = m.publish(ctx, r.Descriptor(), created.Descriptor())
	}
	return err
}

// checkOnLeader deletes a replica that does not hear from a leader any more because its
// range has gone on without it. The index has it from a leader of the present members.
func (m *Manager) checkOnLeader(ctx context.Context, r *kvserver.Replica) error {
	desc := r.Descriptor()
	since, ok := m.leaderless[desc.RangeId]
	switch now := time.Now(); {
	case r.LeaderNode() != 0:
		delete(m.leaderless, desc.RangeId)
		return nil
	case !ok:
		m.leaderless[desc.RangeId] = now
		return nil
	case now.Sub(since) < orphanAfter:
		return nil
	default:
		m.leaderless[desc.RangeId] = now
	}
	newest, err := m.find(ctx, desc.StartKey)
	if err != nil {
		return fmt.Errorf("has no leader, and it is not possible to look up why: %w", err)
	}
	// The replica may itself have the newest descriptor, if the last that it heard from the
	// leader was its own removal.
	if newest.GetRangeId() != desc.RangeId || newest.Generation < desc.Generation ||
		newest.Replica(m.Store.NodeID).GetReplicaId() == r.ID() {
		return nil
	}
	log.Printf("range %d: deleting the replica on this node, node %d, as the range no longer has it", desc.RangeId, m.Store.NodeID)
	delete(m.leaderless, desc.RangeId)
	return m.Store.Remove(r)
}
