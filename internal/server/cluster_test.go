package server

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/client"
	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/raft"
)

// S8 — the M4 verification list from docs/SCOPE.md, over the real transport.

// replicatedState returns everything in n's engine that Raft is responsible for
// keeping identical across nodes.
func replicatedState(t *testing.T, n *Node) map[string]string {
	t.Helper()
	iter, err := n.Engine().NewIterator()
	if err != nil {
		t.Fatal(err)
	}
	defer iter.Close()
	state := make(map[string]string)
	for ok := iter.Seek(nil); ok; ok = iter.Next() {
		if !keys.IsLocal(iter.Key()) {
			state[string(iter.Key())] = string(iter.Value())
		}
	}
	return state
}

// waitForIdenticalState waits until every running node holds the same replicated
// state, compared byte for byte, and returns it.
func (c *testCluster) waitForIdenticalState(timeout time.Duration) map[string]string {
	c.t.Helper()
	var states []map[string]string
	for deadline := time.Now().Add(timeout); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		states = states[:0]
		same := true
		for _, n := range c.running() {
			states = append(states, replicatedState(c.t, n))
			same = same && reflect.DeepEqual(states[0], states[len(states)-1])
		}
		if same {
			return states[0]
		}
	}
	for i, n := range c.running() {
		c.t.Logf("node %d holds %d replicated keys", n.NodeID(), len(states[i]))
	}
	c.t.Fatal("nodes did not converge on identical state")
	return nil
}

// write stores key=value through cli, retrying until a leader acknowledges it.
func write(t *testing.T, cli *client.Client, key, value string) {
	t.Helper()
	var err error
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_, err = cli.Batch(ctx, writeBatch([]byte(key), []byte(value)))
		cancel()
		if err == nil {
			return
		}
	}
	t.Errorf("write %q was never acknowledged: %v", key, err)
}

func read(t *testing.T, cli *client.Client, key string) string {
	t.Helper()
	var err error
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		resp, rerr := cli.Batch(ctx, readBatch([]byte(key)))
		cancel()
		if err = rerr; err == nil {
			return string(resp.Responses[0].GetGet().GetValue().GetRawBytes())
		}
	}
	t.Fatalf("read %q never succeeded: %v", key, err)
	return ""
}

func (c *testCluster) client() *client.Client {
	cli := client.New(c.addrs...)
	c.t.Cleanup(cli.Close)
	return cli
}

func TestHundredKeysConvergeByteForByte(t *testing.T) {
	c := newTestCluster(t, 3)
	waitForClusterLeader(t, c.nodes, 10*time.Second)
	cli := c.client()
	for i := range 100 {
		write(t, cli, fmt.Sprintf("key-%03d", i), fmt.Sprintf("value-%d", i))
	}
	state := c.waitForIdenticalState(10 * time.Second)
	for i := range 100 {
		found := false
		for k := range state {
			found = found || bytes.HasPrefix([]byte(k), fmt.Appendf(nil, "key-%03d", i))
		}
		if !found {
			t.Errorf("key-%03d was acknowledged but is missing from every node", i)
		}
	}
}

// Every write acknowledged before, during or after the loss of the leader must
// be readable afterwards, from the first read on.
func TestLeaderFailoverKeepsAcknowledgedWrites(t *testing.T) {
	c := newTestCluster(t, 3)
	leader := waitForClusterLeader(t, c.nodes, 10*time.Second)

	var next atomic.Int64
	var stop atomic.Bool
	var writers sync.WaitGroup
	for range 4 {
		cli := c.client()
		writers.Go(func() {
			for !stop.Load() {
				i := next.Add(1)
				write(t, cli, fmt.Sprintf("key-%05d", i), fmt.Sprint(i))
			}
		})
	}
	waitForWrites := func(more int64) {
		t.Helper()
		target := next.Load() + more
		for deadline := time.Now().Add(20 * time.Second); next.Load() < target; time.Sleep(10 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("writes stopped making progress")
			}
		}
	}

	waitForWrites(40)
	lost := c.indexOf(leader)
	c.stop(lost)
	waitForWrites(40) // progress here means a new leader took over
	stop.Store(true)
	writers.Wait()

	cli := c.client()
	for i := int64(1); i <= next.Load(); i++ {
		if got := read(t, cli, fmt.Sprintf("key-%05d", i)); got != fmt.Sprint(i) {
			t.Fatalf("key-%05d = %q after failover; its write had been acknowledged", i, got)
		}
	}
	c.start(lost)
	c.waitForIdenticalState(15 * time.Second)
}

// A node that was away long enough to need a snapshot must catch up without
// losing track of who it is. Its identity is read back from disk on the next
// start, so the test restarts it a second time.
func TestNodeKeepsIdentityAcrossSnapshotAndRestart(t *testing.T) {
	c := newTestCluster(t, 3)
	leader := waitForClusterLeader(t, c.nodes, 10*time.Second)
	away := c.indexOf(followerOf(t, c.nodes, leader))
	id, clusterID := c.nodes[away].NodeID(), c.nodes[away].ClusterID()

	c.stop(away)
	cli := c.client()
	for i := range 40 { // several times the snapshot threshold
		write(t, cli, fmt.Sprintf("key-%03d", i), "v")
	}
	c.start(away)
	c.waitForIdenticalState(15 * time.Second)
	if snap, err := raft.NewLSMLogStorage(c.nodes[away].Engine()).Snapshot(); err != nil || snap.IsEmpty() {
		t.Fatalf("precondition: the node should have caught up through a snapshot (err=%v)", err)
	}

	c.stop(away)
	c.start(away)
	if got := c.nodes[away].NodeID(); got != id {
		t.Errorf("node %d came back as node %d", id, got)
	}
	if got := c.nodes[away].ClusterID(); got != clusterID {
		t.Errorf("cluster ID changed from %x to %x", clusterID, got)
	}
	waitForClusterLeader(t, c.nodes, 10*time.Second)
	write(t, cli, "after", "v")
	c.waitForIdenticalState(10 * time.Second)
}

// A field that raft_convert.go forgets is silently zero on the other side. Fill
// in every field so that adding one without converting it fails here.
func TestRaftMessageSurvivesTheWire(t *testing.T) {
	var want raft.Message
	next := uint64(1)
	var fill func(v reflect.Value)
	fill = func(v reflect.Value) {
		switch v.Kind() {
		case reflect.Struct:
			for i := range v.NumField() {
				fill(v.Field(i))
			}
		case reflect.Slice:
			v.Set(reflect.MakeSlice(v.Type(), 2, 2))
			fill(v.Index(0))
			fill(v.Index(1))
		case reflect.Bool:
			v.SetBool(true)
		case reflect.Uint8, reflect.Uint64:
			v.SetUint(next)
			next++
		case reflect.Int32, reflect.Int64:
			v.SetInt(int64(next))
			next++
		default:
			t.Fatalf("teach this test about %s", v.Type())
		}
	}
	fill(reflect.ValueOf(&want).Elem())

	if got := protoToRaftMessage(raftMessageToProto(want)); !reflect.DeepEqual(got, want) {
		t.Errorf("message changed in transit:\n got %+v\nwant %+v", got, want)
	}
}

// After a full outage two of three nodes are a quorum, so the group must come
// back without the third, even when the missing one is the original seed.
func TestQuorumRestartsWithoutSeedNode(t *testing.T) {
	c := newTestCluster(t, 3)
	waitForClusterLeader(t, c.nodes, 10*time.Second)
	write(t, c.client(), "before", "v")
	for i := range c.nodes {
		c.stop(i)
	}

	c.start(1)
	c.start(2)
	if got := read(t, c.client(), "before"); got != "v" {
		t.Fatalf("read %q after restarting a quorum, want the acknowledged value", got)
	}
}
