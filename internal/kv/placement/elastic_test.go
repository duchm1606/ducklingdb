package placement_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/kv/kvtest"
	"github.com/duchm1606/ducklingdb/internal/kv/placement"
	"github.com/duchm1606/ducklingdb/internal/kv/txncoord"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"google.golang.org/protobuf/proto"
)

const elasticRangeBytes = 16 << 10

// newElasticCluster returns a cluster of one node that others can join.
func newElasticCluster(t *testing.T) *kvtest.Cluster {
	return kvtest.New(t, kvtest.Options{DeadAfter: 500 * time.Millisecond,
		Placement: &placement.Config{MaxRangeBytes: elasticRangeBytes, Turn: 200 * time.Millisecond}})
}

// waitForPlacement waits until every range has three voters, all on these nodes, which have
// about as many each, and until the nodes have no other replicas.
func waitForPlacement(t *testing.T, c *kvtest.Cluster, nodes ...int32) {
	t.Helper()
	kvtest.Eventually(t, "three replicas of each range", func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		ranges, err := placement.Ranges(ctx, c.Node(nodes[0]).DB)
		if err != nil {
			return err
		}
		count := make(map[int32]int)
		for _, desc := range ranges {
			if len(desc.Replicas) != 3 {
				return fmt.Errorf("range %d has %d replicas", desc.RangeId, len(desc.Replicas))
			}
			for _, m := range desc.Replicas {
				if m.Learner {
					return fmt.Errorf("node %d is still a learner of range %d", m.NodeId, desc.RangeId)
				}
				count[m.NodeId]++
			}
		}
		for _, n := range nodes {
			if have := len(c.Node(n).Store.Replicas()); have != count[n] {
				return fmt.Errorf("node %d has %d replicas and should have %d", n, have, count[n])
			}
			if average := 3 * len(ranges) / len(nodes); count[n] < average-1 || count[n] > average+2 {
				return fmt.Errorf("the replicas are distributed like this: %v", count)
			}
			delete(count, n)
		}
		if len(count) > 0 {
			return fmt.Errorf("there are replicas on other nodes: %v", count)
		}
		return nil
	})
}

// checkRows fails unless each of these nodes finds all that fill has written.
func checkRows(t *testing.T, c *kvtest.Cluster, count int, nodes ...int32) {
	t.Helper()
	for _, n := range nodes {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		if err := c.Node(n).DB.Run(ctx, pb.Isolation_SERIALIZABLE, func(ctx context.Context, txn *txncoord.Txn) error {
			rows, err := txn.Scan(ctx, []byte("a"), nil, 0)
			if len(rows) != count {
				t.Errorf("node %d finds %d rows, want %d", n, len(rows), count)
			}
			return err
		}); err != nil {
			t.Errorf("node %d cannot read: %v", n, err)
		}
		cancel()
	}
}

// checkEngines waits until all replicas of a range on these nodes are the same, and the
// nodes have nothing that is not a part of them.
func checkEngines(t *testing.T, c *kvtest.Cluster, nodes ...int32) {
	t.Helper()
	kvtest.Eventually(t, "the same data everywhere", func() error {
		content := make(map[int64]string) // of each range
		for _, id := range nodes {
			n := c.Node(id)
			it, err := n.Engine.NewIterator()
			if err != nil {
				return err
			}
			defer it.Close()
			dump := func(span keys.Span) (out string, count int) {
				for _, part := range span.Engine() {
					for ok := it.Seek(part.Start); ok && part.Contains(it.Key()); ok = it.Next() {
						out += fmt.Sprintf("%q=%x\n", it.Key(), sha256.Sum256(it.Value()))
						count++
					}
				}
				return out, count
			}
			total := 0
			for _, r := range n.Store.Replicas() {
				desc := r.Descriptor()
				have, count := dump(desc.Span())
				total += count
				if other, ok := content[desc.RangeId]; ok && other != have {
					return fmt.Errorf("node %d has something else in range %d than another one", id, desc.RangeId)
				}
				content[desc.RangeId] = have
			}
			if _, all := dump(keys.Span{}); all != total {
				return fmt.Errorf("node %d has %d entries, of which %d belong to its replicas", id, all, total)
			}
		}
		return nil
	})
}

// A cluster grows from one node to four, and then loses the founder.
func TestClusterGrowsAndHeals(t *testing.T) {
	c := newElasticCluster(t)
	fill(t, c, "a", 150, 1<<10)
	c.AddNode()
	time.Sleep(500 * time.Millisecond)
	for _, r := range c.Node(1).Store.Replicas() {
		if n := len(r.Descriptor().Replicas); n != 1 {
			t.Fatalf("range %d has %d replicas on two nodes, which is worse than one", r.Descriptor().RangeId, n)
		}
	}
	c.AddNode()
	waitForPlacement(t, c, 1, 2, 3)
	c.AddNode()
	waitForPlacement(t, c, 1, 2, 3, 4)
	c.Stop(1)
	waitForPlacement(t, c, 2, 3, 4)
	checkRows(t, c, 150, 2, 3, 4)
	c.Stop(3) // which the ranges can do without, now that they have three replicas again
	checkRows(t, c, 150, 2, 4)
	checkEngines(t, c, 2, 4)
}

// A node is replaced while it is away. When it is back, it finds out what it has missed,
// and gets some of the replicas again.
func TestReplacedNodeComesBack(t *testing.T) {
	c := newElasticCluster(t)
	for range 3 {
		c.AddNode()
	}
	fill(t, c, "a", 150, 1<<10)
	waitForPlacement(t, c, 1, 2, 3, 4)
	c.Stop(2)
	waitForPlacement(t, c, 1, 3, 4)
	fill(t, c, "b", 100, 1<<10) // so that it lacks some splits, too
	waitForPlacement(t, c, 1, 3, 4)
	c.Start(2, c.Node(2).Engine)
	waitForPlacement(t, c, 1, 2, 3, 4)
	checkRows(t, c, 250, 1, 2, 3, 4)
	checkEngines(t, c, 1, 2, 3, 4)
}

// A replica has lost touch with its leader. That alone is no reason to delete it, and
// neither is an index that has not been brought up to date yet.
func TestReplicaIsOnlyDeletedOnGoodGrounds(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3})
	c.Split("m", 2)
	n := c.Node(3)
	replica := n.Store.Replica(2)
	c.MoveLeader(2, 1)
	c.Filter(func(from, to int32, m *pb.RaftMessage) bool { return m.RangeId != 2 || from != 3 && to != 3 })
	m := placement.New(placement.Config{Store: n.Store, DB: n.DB, AnnounceFirst: func(*pb.RangeDescriptor) {}})
	enter := func(generation int64) {
		first := proto.CloneOf(n.Store.Replica(1).Descriptor())
		second := proto.CloneOf(replica.Descriptor())
		second.Generation = generation
		second.Replicas = second.Replicas[:2]
		for _, desc := range []*pb.RangeDescriptor{first, second} {
			if done, err := m.Publish(context.Background(), desc); err != nil || !done {
				t.Fatal(done, err)
			}
		}
	}
	enter(replica.Descriptor().Generation - 1)
	ctx, cancel := context.WithCancel(context.Background())
	var running sync.WaitGroup
	running.Go(func() { m.Run(ctx) })
	defer running.Wait()
	defer cancel()
	time.Sleep(2500 * time.Millisecond) // time enough for two looks
	if replica.LeaderNode() != 0 {
		t.Error("precondition: the replica still knows a leader")
	}
	if n.Store.Replica(2) != replica {
		t.Fatal("the replica is gone")
	}
	enter(replica.Descriptor().Generation + 1)
	kvtest.Eventually(t, "deletion of the replica", func() error {
		if n.Store.Replica(2) != nil {
			return errors.New("it is still there")
		}
		return nil
	})
}

// A replica can still learn from the leader that it has been removed. Then it knows as much
// as the index has, and there will be nothing newer unless the range changes again.
func TestReplicaThatHasSeenItsRemovalIsDeleted(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3})
	c.Split("m", 2)
	c.MoveLeader(2, 1)
	n := c.Node(3)
	replica := n.Store.Replica(2)
	kvtest.Eventually(t, "a replica that is up to date", func() error {
		if have, want := replica.Descriptor(), c.Node(1).Store.Replica(2).Descriptor(); have.Generation != want.Generation || replica.LeaderNode() != 1 {
			return fmt.Errorf("node 3 has %v, and node 1 %v", have, want)
		}
		return nil
	})
	var mu sync.Mutex
	var removal *pb.RaftMessage
	c.Filter(func(from, to int32, m *pb.RaftMessage) bool {
		mu.Lock()
		defer mu.Unlock()
		if m.RangeId == 2 && to == 3 && len(m.Entries) > 0 {
			removal = proto.CloneOf(m)
		}
		return true
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := c.Node(1).Store.Replica(2).RemoveReplica(ctx, 3); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	removal.Commit = removal.Entries[len(removal.Entries)-1].Index // as the leader could have told it
	mu.Unlock()
	n.Store.HandleRaftMessages([]*pb.RaftMessage{removal})
	kvtest.Eventually(t, "the removal on node 3", func() error {
		if desc := replica.Descriptor(); desc.Replica(3) != nil {
			return fmt.Errorf("it has %v", desc)
		}
		return nil
	})

	m := placement.New(placement.Config{Store: n.Store, DB: n.DB, AnnounceFirst: func(*pb.RangeDescriptor) {}})
	for _, id := range []int64{1, 2} {
		if done, err := m.Publish(ctx, c.Node(1).Store.Replica(id).Descriptor()); err != nil || !done {
			t.Fatal(done, err)
		}
	}
	running, stop := context.WithCancel(ctx)
	var worker sync.WaitGroup
	worker.Go(func() { m.Run(running) })
	defer worker.Wait()
	defer stop()
	kvtest.Eventually(t, "deletion of the replica", func() error {
		if n.Store.Replica(2) != nil {
			return errors.New("it is still there")
		}
		return nil
	})
}
