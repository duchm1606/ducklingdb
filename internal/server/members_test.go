package server

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/storage/lsm"
)

func TestNodesJoinThroughAnyMember(t *testing.T) {
	t.Parallel()
	first := startNode(t, NodeConfig{Addr: "127.0.0.1:0", DataDir: t.TempDir()})
	second := startNode(t, NodeConfig{Addr: "127.0.0.1:0", DataDir: t.TempDir(), JoinAddrs: []string{first.RPCAddr()}})
	var mu sync.Mutex
	ids := map[NodeID]bool{first.NodeID(): true, second.NodeID(): true}
	var joining sync.WaitGroup
	for i := range 6 {
		dir := t.TempDir()
		joining.Go(func() {
			n, err := NewNode(NodeConfig{Addr: "127.0.0.1:0", DataDir: dir, JoinAddrs: []string{[]*Node{first, second}[i%2].RPCAddr()}})
			if err != nil {
				t.Error(err)
				return
			}
			defer n.Stop()
			if n.ClusterID() != first.ClusterID() {
				t.Errorf("node %d is a member of cluster %x, want %x", n.NodeID(), n.ClusterID(), first.ClusterID())
			}
			mu.Lock()
			defer mu.Unlock()
			ids[n.NodeID()] = true
		})
	}
	joining.Wait()
	if len(ids) != 8 {
		t.Errorf("8 nodes have got the IDs %v", slices.Sorted(maps.Keys(ids)))
	}
}

// Who starts a whole cluster at once should not have to care about the order.
func TestJoinWaitsForTheFounder(t *testing.T) {
	t.Parallel()
	addr := freeAddr(t)
	dir := t.TempDir()
	joined := make(chan error, 1)
	go func() {
		n, err := NewNode(NodeConfig{Addr: "127.0.0.1:0", DataDir: dir, JoinAddrs: []string{addr}})
		if err == nil {
			n.Stop()
		}
		joined <- err
	}()
	select {
	case err := <-joined:
		t.Fatalf("joined a cluster that does not exist, or gave up at once: %v", err)
	case <-time.After(time.Second):
	}
	startNode(t, NodeConfig{Addr: addr, DataDir: t.TempDir()})
	if err := <-joined; err != nil {
		t.Error(err)
	}
}

// A node that could not join is not a member of anything, and can try again elsewhere.
func TestFailedJoinLeavesNoTrace(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if n, err := NewNode(NodeConfig{Addr: "127.0.0.1:0", DataDir: dir, JoinAddrs: []string{freeAddr(t)}, JoinTimeout: 500 * time.Millisecond}); err == nil {
		n.Stop()
		t.Fatal("joined through an address where nobody is")
	}
	first := startNode(t, NodeConfig{Addr: "127.0.0.1:0", DataDir: t.TempDir()})
	n := startNode(t, NodeConfig{Addr: "127.0.0.1:0", DataDir: dir, JoinAddrs: []string{first.RPCAddr()}})
	if n.ClusterID() != first.ClusterID() {
		t.Error("it is not in the cluster that it joined")
	}
}

func TestDirectoryOfUnknownOriginIsRefused(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	engine, err := lsm.OpenLSM(lsm.LSMOptions{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	key := keys.Local("node-id") // of an older version
	if err := engine.Put(key, []byte("7")); err != nil {
		t.Fatal(err)
	}
	engine.Close()
	if n, err := NewNode(NodeConfig{Addr: "127.0.0.1:0", DataDir: dir}); err == nil {
		n.Stop()
		t.Fatal("a node has started with data that is not its own")
	}
	if engine, err = lsm.OpenLSM(lsm.LSMOptions{Dir: dir}); err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	if v, err := engine.Get(key); err != nil || string(v) != "7" {
		t.Errorf("the data was changed: %q, %v", v, err)
	}
}

// A node that has moved tells the others, even if none of them was there at that time.
func TestNodesFindEachOtherAtNewAddresses(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, NodeConfig{})
	c.write("k", "before")
	c.stop(2)
	c.stop(1)
	c.addrs[1] = freeAddr(t)
	c.clients[1] = dialNode(t, c.addrs[1])
	c.start(1)
	c.write("k", "after")
	c.stop(0)
	// Node 3 has never heard of the new address of node 2, but node 2 finds it.
	c.start(2)
	if got := c.read("k"); got != "after" {
		t.Errorf("read %q, want the last value written", got)
	}
}

// A member that has lost its disk and is started like the first time founds a new cluster,
// at an address and with a node ID where the others expect one of theirs. Neither cluster
// must take notice of the other.
func TestClustersKeepApart(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, NodeConfig{})
	c.write("k", "old")
	c.stop(0)
	c.dirs[0] = t.TempDir()
	c.start(0)
	if c.nodes[0].NodeID() != 1 || c.nodes[0].ClusterID() == c.nodes[1].ClusterID() {
		t.Fatal("precondition: it should be the first node of another cluster")
	}
	time.Sleep(10 * c.cfg.HeartbeatInterval) // for them to get in touch
	lone, others := c.nodes[0], &testCluster{t: t, clients: c.clients[1:]}
	if m := lone.Members(); len(m) != 1 {
		t.Errorf("the new cluster takes %v for its members", m)
	}
	if d := lone.store.Replica(1).Descriptor(); len(d.Replicas) != 1 {
		t.Errorf("the new cluster has given replicas to %v", d.Replicas)
	}
	others.write("k", "new")
	if got := others.read("k"); got != "new" {
		t.Errorf("the old cluster has %q, want what was written last", got)
	}
	if got := (&testCluster{t: t, clients: c.clients[:1]}).read("k"); got != "" {
		t.Errorf("the new cluster has %q, but nothing has been written there", got)
	}
}

func TestStatus(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, NodeConfig{MaxRangeBytes: 1 << 10, DeadAfter: 5 * time.Second})
	for i := range 60 {
		c.write(fmt.Sprintf("key-%03d", i), strings.Repeat("v", 50))
	}
	const live, silent, dead = pb.NodeStatus_LIVE, pb.NodeStatus_SILENT, pb.NodeStatus_DEAD
	// check waits until the nodes at these indexes all say that the nodes are in these states.
	check := func(ask []int, want ...pb.NodeStatus_State) {
		t.Helper()
		eventually(t, fmt.Sprintf("nodes in the states %v", want), func() error {
			for _, i := range ask {
				st, err := c.status(i)
				if err != nil {
					return err
				}
				if st.Self.NodeId != int32(i+1) || !bytes.Equal(st.Self.ClusterId, c.nodes[i].id.ClusterId) {
					return fmt.Errorf("node %d says it is %v", i+1, st.Self)
				}
				if len(st.Nodes) != len(want) {
					return fmt.Errorf("node %d knows %v", i+1, st.Nodes)
				}
				leads, ranges := 0, len(st.Ranges)
				for j, n := range st.Nodes {
					if n.NodeId != int32(j+1) || n.Address != c.addrs[j] || n.State != want[j] {
						return fmt.Errorf("node %d says about node %d: %v", i+1, j+1, n)
					}
					if n.State == live && int(n.Load.GetRanges()) != ranges {
						return fmt.Errorf("node %d says that node %d has %v of %d ranges", i+1, j+1, n.Load, ranges)
					}
					if n.State == live {
						leads += int(n.Load.GetLeads())
					}
				}
				if leads != ranges {
					return fmt.Errorf("node %d says that %d of %d ranges are led", i+1, leads, ranges)
				}
			}
			return nil
		})
	}
	eventually(t, "several ranges", func() error {
		st, err := c.status(0)
		if err != nil || len(st.Ranges) < 3 {
			return fmt.Errorf("there are %d ranges; %v", len(st.GetRanges()), err)
		}
		for i, desc := range st.Ranges {
			if i > 0 && !bytes.Equal(desc.StartKey, st.Ranges[i-1].EndKey) {
				return fmt.Errorf("range %d does not begin where range %d ends", desc.RangeId, st.Ranges[i-1].RangeId)
			}
		}
		return nil
	})
	check([]int{0, 1, 2}, live, live, live)
	c.stop(1)
	check([]int{0, 2}, live, silent, live)
	check([]int{0, 2}, live, dead, live)
	c.start(1)
	check([]int{0, 1, 2}, live, live, live)

	// The status is most needed when nothing works any more.
	c.stop(1)
	c.stop(2)
	eventually(t, "status without a quorum", func() error {
		st, err := c.status(0)
		if err != nil {
			return err
		}
		if len(st.Nodes) != 3 || st.Nodes[0].State != live || st.Nodes[1].State != dead || st.Nodes[2].State != dead || st.RangesError == "" {
			return fmt.Errorf("the only node left says %v", st)
		}
		return nil
	})
}

func TestClocksAreCompared(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, NodeConfig{})
	eventually(t, "measurements by all nodes", func() error {
		for _, n := range c.nodes {
			for _, other := range c.nodes {
				if _, ok := n.clockMonitor.GetOffset(other.Self()); !ok && n != other {
					return fmt.Errorf("node %d does not know the clock of node %d", n.Self(), other.Self())
				}
			}
		}
		return nil
	})
}
