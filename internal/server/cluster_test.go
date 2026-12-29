package server

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/duchm1606/ducklingdb/internal/proto"
)

func TestAnyNodeServesAnyKey(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, 1<<10) // so there are several ranges
	for i := range 100 {
		c.write(fmt.Sprintf("key-%03d", i), fmt.Sprintf("value-%d", i))
	}
	eventually(t, "splits", func() error {
		if n := len(c.nodes[0].Store().Replicas()); n < 3 {
			return fmt.Errorf("there are %d ranges", n)
		}
		return nil
	})
	for i := range 100 {
		if got, want := c.read(fmt.Sprintf("key-%03d", i)), fmt.Sprintf("value-%d", i); got != want {
			t.Errorf("key-%03d = %q, want %q", i, got, want)
		}
	}
	c.waitForIdenticalState()
}

// Only the leader may answer, even if others have what is asked for: it could be old.
func TestFollowerNamesTheLeader(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, 0)
	c.write("k", "v")
	c.waitForIdenticalState()
	leader := c.leader()
	follower := (leader + 1) % 3
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := c.clients[follower].Batch(ctx, &pb.BatchRequest{
		Header: &pb.Header{RangeId: 1}, Requests: []*pb.RequestUnion{get("k")}})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := resp.Misrouted.GetLeaderNodeId(), int32(c.nodes[leader].NodeID()); got != want || len(resp.Responses) > 0 {
		t.Fatalf("the follower answered %v, want a reference to node %d", resp, want)
	}
}

// Every write acknowledged before, during or after the loss of the leader must
// be readable afterwards, from the first read on.
func TestLeaderFailoverKeepsAcknowledgedWrites(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, 0)
	leader := c.leader()

	var next, acknowledged atomic.Int64
	var stop atomic.Bool
	var writers sync.WaitGroup
	for range 4 {
		writers.Go(func() {
			for !stop.Load() {
				i := next.Add(1)
				c.write(fmt.Sprintf("key-%05d", i), fmt.Sprint(i))
				acknowledged.Add(1)
			}
		})
	}
	waitForWrites := func(more int64) {
		t.Helper()
		target := acknowledged.Load() + more
		eventually(t, "progress", func() error {
			if n := acknowledged.Load(); n < target {
				return fmt.Errorf("%d writes so far, want %d", n, target)
			}
			return nil
		})
	}
	waitForWrites(40)
	c.stop(leader)
	waitForWrites(40) // progress here means a new leader took over
	stop.Store(true)
	writers.Wait()

	for i := int64(1); i <= next.Load(); i++ {
		if got := c.read(fmt.Sprintf("key-%05d", i)); got != fmt.Sprint(i) {
			t.Fatalf("key-%05d = %q after failover; its write had been acknowledged", i, got)
		}
	}
	c.start(leader)
	c.waitForIdenticalState()
}

// A node that was away long enough to need a snapshot must catch up without
// losing track of who it is. Its identity is read back from disk on the next
// start, so the test restarts it a second time.
func TestNodeKeepsIdentityAcrossSnapshotAndRestart(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, 0)
	away := (c.leader() + 1) % 3
	id, clusterID := c.nodes[away].NodeID(), c.nodes[away].ClusterID()

	c.stop(away)
	for i := range 40 { // more than the others keep in their logs
		c.write(fmt.Sprintf("key-%03d", i), strings.Repeat("v", 100<<10))
	}
	c.start(away)
	c.waitForIdenticalState()
	if n := c.nodes[away].Store().Replica(1).Written(); n > 2<<20 {
		t.Fatalf("precondition: the node should have caught up through a snapshot, but it has applied %d bytes", n)
	}

	c.stop(away)
	c.start(away)
	if got := c.nodes[away].NodeID(); got != id {
		t.Errorf("node %d came back as node %d", id, got)
	}
	if got := c.nodes[away].ClusterID(); got != clusterID {
		t.Errorf("cluster ID changed from %x to %x", clusterID, got)
	}
	c.leader()
	c.write("after", "v")
	c.waitForIdenticalState()
}

// After a full outage two of three nodes are a quorum, so the group must come
// back without the third, even when the missing one is the original seed.
func TestQuorumRestartsWithoutSeedNode(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, 0)
	c.write("before", "v")
	for i := range c.nodes {
		c.stop(i)
	}
	c.start(1)
	c.start(2)
	if got := c.read("before"); got != "v" {
		t.Fatalf("read %q after restarting a quorum, want the acknowledged value", got)
	}
}
