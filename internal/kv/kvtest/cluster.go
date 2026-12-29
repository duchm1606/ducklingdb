// Package kvtest runs clusters of stores within a test. All is as in production, except
// for the network, which the test controls, and which is a function call, and for the disk,
// which is not waited for.
package kvtest

import (
	"context"
	"errors"
	"iter"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/kv/kvserver"
	"github.com/duchm1606/ducklingdb/internal/kv/placement"
	"github.com/duchm1606/ducklingdb/internal/kv/router"
	"github.com/duchm1606/ducklingdb/internal/kv/txncoord"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/storage"
	"github.com/duchm1606/ducklingdb/internal/storage/lsm"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
)

// MaxOffset is what the clocks of a cluster may differ by.
const MaxOffset = 500 * time.Millisecond

// Skew is the clock of a node that is ahead by so much, or behind if it is negative.
type Skew time.Duration

func (s Skew) Now() int64 { return time.Now().Add(time.Duration(s)).UnixNano() }

type Options struct {
	Nodes        int                             // 0 stands for 1
	Wall         func(node int32) hlc.WallClock  // nil for the system's clock
	Engine       func(node int32) storage.Engine // nil for an LSM engine that does not wait for the disk
	LogRetention int                             // see kvserver.StoreConfig
	Placement    *placement.Config               // nil if ranges are not to be looked after
}

// Cluster is a set of nodes with one range at first, of which all have a replica.
type Cluster struct {
	t    testing.TB
	opts Options

	mu     sync.RWMutex
	nodes  map[int32]*Node
	cut    map[int32]bool
	filter func(from, to int32, m *pb.RaftMessage) bool
}

// Node is a member of the cluster. It has another one after a restart.
type Node struct {
	ID     int32
	Engine storage.Engine
	Clock  *hlc.Clock
	Store  *kvserver.Store
	Router *router.Router
	DB     *txncoord.DB

	// Snapshots counts those that the node has installed.
	Snapshots atomic.Int64

	cluster *Cluster
	running atomic.Bool
	stop    func()
}

// New starts a cluster that is shut down when the test ends.
func New(t testing.TB, opts Options) *Cluster {
	t.Helper()
	if opts.Nodes == 0 {
		opts.Nodes = 1
	}
	c := &Cluster{t: t, opts: opts, nodes: make(map[int32]*Node), cut: make(map[int32]bool)}
	var ids []int32
	for i := range opts.Nodes {
		ids = append(ids, int32(i+1))
	}
	for _, id := range ids {
		engine := c.newEngine(id)
		if err := kvserver.Bootstrap(engine, ids); err != nil {
			t.Fatal(err)
		}
		c.Start(id, engine)
	}
	return c
}

func (c *Cluster) newEngine(id int32) storage.Engine {
	c.t.Helper()
	if c.opts.Engine != nil {
		return c.opts.Engine(id)
	}
	engine, err := lsm.OpenLSM(lsm.LSMOptions{Dir: c.t.TempDir()})
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(func() { engine.Close() })
	return impatient{engine}
}

// impatient is an engine that does not wait for the disk. That makes no difference to
// a test, as its nodes only crash in ways that leave the engine open, but it saves most of
// the time.
type impatient struct{ storage.Engine }

func (e impatient) NewBatch() storage.Batch { return impatientBatch{e.Engine.NewBatch()} }

type impatientBatch struct{ storage.Batch }

func (b impatientBatch) Commit() error { return b.CommitNoSync() }

// Start brings up a node with what is in engine.
func (c *Cluster) Start(id int32, engine storage.Engine) *Node {
	c.t.Helper()
	var wall hlc.WallClock = hlc.SystemWallClock()
	if c.opts.Wall != nil {
		wall = c.opts.Wall(id)
	}
	n := &Node{ID: id, Engine: engine, Clock: hlc.NewClock(wall, MaxOffset), cluster: c}
	n.Router = router.New(peers{n})
	n.Store = kvserver.NewStore(kvserver.StoreConfig{
		NodeID: id, Engine: engine, Clock: n.Clock, Transport: raftLink{n}, Sender: n.Router, LogRetention: c.opts.LogRetention})
	n.DB = txncoord.NewDB(n.Router, n.Clock)
	c.mu.Lock()
	c.nodes[id] = n
	c.mu.Unlock()
	if err := n.Store.Start(); err != nil {
		c.t.Fatal(err)
	}
	n.running.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	var workers sync.WaitGroup
	if c.opts.Placement != nil {
		cfg := *c.opts.Placement
		cfg.Store, cfg.DB, cfg.AnnounceFirst = n.Store, n.DB, func(*pb.RangeDescriptor) {}
		workers.Go(func() { placement.New(cfg).Run(ctx) })
	}
	n.stop = sync.OnceFunc(func() {
		n.running.Store(false)
		cancel()
		n.DB.Close() // or a transaction could take its time to clean up
		workers.Wait()
		n.Store.Stop()
	})
	c.t.Cleanup(n.stop) // before the engine is closed, as that was opened earlier
	return n
}

// Stop shuts a node down. Its engine stays open.
func (c *Cluster) Stop(id int32) { c.Node(id).stop() }

// Restart stops a node and brings it up again, with nothing but what is in its engine.
func (c *Cluster) Restart(id int32) *Node {
	c.t.Helper()
	c.Stop(id)
	return c.Start(id, c.Node(id).Engine)
}

func (c *Cluster) Node(id int32) *Node {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.nodes[id]
}

// Nodes returns all nodes, by ID.
func (c *Cluster) Nodes() []*Node {
	var out []*Node
	for i := range c.opts.Nodes {
		out = append(out, c.Node(int32(i+1)))
	}
	return out
}

// Partition cuts a node off from the others.
func (c *Cluster) Partition(id int32) { c.setCut(id, true) }

// Heal undoes Partition.
func (c *Cluster) Heal(id int32) { c.setCut(id, false) }

func (c *Cluster) setCut(id int32, cut bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cut[id] = cut
}

// Filter drops the Raft messages for which keep returns false. It is asked about
// snapshots, too.
func (c *Cluster) Filter(keep func(from, to int32, m *pb.RaftMessage) bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.filter = keep
}

var errUnreachable = errors.New("kvtest: the node cannot be reached")

// reachable reports whether a node runs and is connected to the others.
func (c *Cluster) reachable(n *Node) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return n.running.Load() && !c.cut[n.ID]
}

// peer returns the node to which another wants to talk, or an error if it cannot.
func (c *Cluster) peer(from, to int32) (*Node, error) {
	n := c.Node(to)
	if n == nil || !n.running.Load() || from != to && !(c.reachable(n) && c.reachable(c.Node(from))) {
		return nil, errUnreachable
	}
	return n, nil
}

func (c *Cluster) passes(from, to int32, m *pb.RaftMessage) bool {
	c.mu.RLock()
	keep := c.filter
	c.mu.RUnlock()
	return keep == nil || keep(from, to, m)
}

// Leader waits until a range has a leader that the others can reach, and returns it.
func (c *Cluster) Leader(rangeID int64) (*Node, *kvserver.Replica) {
	c.t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if n, r := c.FindLeader(rangeID); r != nil {
			return n, r
		}
	}
	c.t.Fatalf("range %d has no leader", rangeID)
	return nil, nil
}

// FindLeader returns the leader of a range if there is one now. If several nodes believe
// to be, it is the one that was elected last.
func (c *Cluster) FindLeader(rangeID int64) (node *Node, replica *kvserver.Replica) {
	for _, n := range c.Nodes() {
		r := n.Store.Replica(rangeID)
		if r == nil || r.LeaderTerm() == 0 || !c.reachable(n) {
			continue
		}
		if replica == nil || r.LeaderTerm() > replica.LeaderTerm() {
			node, replica = n, r
		}
	}
	return node, replica
}

// Split makes key the first of a new range with this ID, and waits until all nodes that
// can be reached know.
func (c *Cluster) Split(key string, newRangeID int64) {
	c.t.Helper()
	Eventually(c.t, "split at "+key, func() error {
		_, r := c.Leader(c.rangeOf(key))
		if string(r.Descriptor().StartKey) == key {
			return nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return r.Split(ctx, []byte(key), newRangeID)
	})
	Eventually(c.t, "the new range on all nodes", func() error {
		for _, n := range c.Nodes() {
			if c.reachable(n) && n.Store.Replica(newRangeID) == nil {
				return errors.New("a node does not have it")
			}
		}
		return nil
	})
}

// MoveLeader makes a node lead a range, or any other than now if to is 0. It takes the
// place of any Filter.
func (c *Cluster) MoveLeader(rangeID int64, to int32) {
	c.t.Helper()
	for {
		old, _ := c.Leader(rangeID)
		if old.ID == to {
			return
		}
		c.Filter(func(from, to int32, m *pb.RaftMessage) bool {
			return m.RangeId != rangeID || from != old.ID && to != old.ID
		})
		Eventually(c.t, "another leader", func() error {
			if n, _ := c.FindLeader(rangeID); n == nil || n == old {
				return errors.New("there is none")
			}
			return nil
		})
		c.Filter(nil)
		if to == 0 {
			return
		}
	}
}

// rangeOf returns the ID of the range that holds key according to the newest descriptor.
func (c *Cluster) rangeOf(key string) int64 {
	var newest *pb.RangeDescriptor
	for _, n := range c.Nodes() {
		for _, r := range n.Store.Replicas() {
			if d := r.Descriptor(); d.Span().Contains([]byte(key)) && d.Generation > newest.GetGeneration() {
				newest = d
			}
		}
	}
	return newest.GetRangeId()
}

// Eventually calls f until it returns nil.
func Eventually(t testing.TB, what string, f func() error) {
	t.Helper()
	var err error
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(2 * time.Millisecond) {
		if err = f(); err == nil {
			return
		}
	}
	t.Fatalf("%s: %v", what, err)
}

// Batch sends a batch from this node to whatever ranges it is for.
func (n *Node) Batch(ctx context.Context, req *pb.BatchRequest) (*pb.BatchResponse, error) {
	return n.Router.Batch(ctx, req)
}

// raftLink implements kvserver.Transport.
type raftLink struct{ from *Node }

func (l raftLink) Send(to int32, msgs []*pb.RaftMessage) {
	n, err := l.from.cluster.peer(l.from.ID, to)
	if err != nil {
		return
	}
	for _, m := range msgs {
		if l.from.cluster.passes(l.from.ID, to, m) {
			n.Store.HandleRaftMessages([]*pb.RaftMessage{m})
		}
	}
}

func (l raftLink) SendSnapshot(ctx context.Context, to int32, chunks iter.Seq2[*pb.SnapshotChunk, error]) error {
	n, err := l.from.cluster.peer(l.from.ID, to)
	if err != nil {
		return err
	}
	for c, err := range chunks {
		if err != nil || !l.from.cluster.passes(l.from.ID, to, c.Message) {
			return errors.Join(errUnreachable, err)
		}
		break
	}
	if err := n.Store.InstallSnapshot(ctx, chunks); err != nil {
		return err
	}
	n.Snapshots.Add(1)
	return nil
}

// peers implements router.Nodes.
type peers struct{ from *Node }

func (p peers) Self() int32 { return p.from.ID }

func (p peers) Send(ctx context.Context, to int32, req *pb.BatchRequest) (*pb.BatchResponse, error) {
	n, err := p.from.cluster.peer(p.from.ID, to)
	if err != nil {
		return nil, err
	}
	return n.Store.Send(ctx, req)
}

func (p peers) FirstRange() *pb.RangeDescriptor {
	if r := p.from.Store.Replica(1); r != nil {
		return r.Descriptor()
	}
	return nil
}
