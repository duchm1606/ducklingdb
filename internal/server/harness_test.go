package server

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var portsTaken atomic.Int32

// freeAddr returns a loopback address where nothing is listening, and which nobody else gets
// in this process or, most likely, in others that run tests now. The nodes of a cluster need
// one to be found again after a restart. The port is not one of those that the system gives
// to connections, or one of them could take it while a node is down.
func freeAddr(t *testing.T) string {
	t.Helper()
	for range 100 {
		addr := fmt.Sprintf("127.0.0.1:%d", 10000+(os.Getpid()*100+int(portsTaken.Add(1)))%20000)
		if l, err := net.Listen("tcp", addr); err == nil {
			l.Close()
			return addr
		}
	}
	t.Fatal("no port is free")
	return ""
}

// testCluster is a cluster of nodes as in production, down to the network and the disk.
// They can be stopped, and restarted on the same address and data directory.
type testCluster struct {
	t     *testing.T
	cfg   NodeConfig // what all nodes have in common
	addrs []string
	dirs  []string
	nodes []*Node // nil while stopped

	mu      sync.Mutex // so that nodes can be added while others use the cluster
	clients []pb.InternalClient
}

// newTestCluster starts n nodes, at least three, and waits until each range has replicas on
// three of them.
func newTestCluster(t *testing.T, n int, cfg NodeConfig) *testCluster {
	t.Helper()
	cfg.HeartbeatInterval = 200 * time.Millisecond
	c := &testCluster{t: t, cfg: cfg}
	t.Cleanup(func() {
		for i := range c.nodes {
			c.stop(i)
		}
	})
	for range n {
		c.add()
	}
	c.waitForPlacement()
	return c
}

// add starts a new node, and returns its index. The first one founds the cluster. The others
// join through the first one that runs, and have to find out about the rest.
func (c *testCluster) add() int {
	c.t.Helper()
	var seeds []string
	if i := slices.IndexFunc(c.nodes, func(n *Node) bool { return n != nil }); i >= 0 {
		seeds = []string{c.addrs[i]}
	}
	addr := freeAddr(c.t)
	c.addrs = append(c.addrs, addr)
	c.dirs = append(c.dirs, c.t.TempDir())
	c.nodes = append(c.nodes, nil)
	client := dialNode(c.t, addr)
	c.mu.Lock()
	c.clients = append(c.clients, client)
	c.mu.Unlock()
	c.run(len(c.nodes)-1, seeds)
	return len(c.nodes) - 1
}

// start brings a node up again. It has to find the others by itself.
func (c *testCluster) start(i int) {
	c.t.Helper()
	c.run(i, nil)
}

func (c *testCluster) run(i int, seeds []string) {
	c.t.Helper()
	cfg := c.cfg
	cfg.Addr, cfg.DataDir, cfg.JoinAddrs = c.addrs[i], c.dirs[i], seeds
	node, err := NewNode(cfg)
	if err != nil {
		c.t.Fatalf("start node at index %d: %v", i, err)
	}
	node.Start()
	c.nodes[i] = node
}

func (c *testCluster) stop(i int) {
	if c.nodes[i] != nil {
		c.nodes[i].Stop()
		c.nodes[i] = nil
	}
}

func (c *testCluster) running() []*Node {
	return slices.DeleteFunc(slices.Clone(c.nodes), func(n *Node) bool { return n == nil })
}

// status asks the node at index i.
func (c *testCluster) status(i int) (*pb.StatusResponse, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.clients[i].Status(ctx, &pb.StatusRequest{})
}

// waitForPlacement waits until each range has voters on three of the running nodes, and no
// other replicas.
func (c *testCluster) waitForPlacement() {
	c.t.Helper()
	eventually(c.t, "enough replicas on running nodes", func() error {
		running := make(map[int32]bool)
		var ask int
		for i, n := range c.nodes {
			if n != nil {
				running[n.Self()] = true
				ask = i
			}
		}
		st, err := c.status(ask)
		if err != nil {
			return err
		}
		if st.RangesError != "" || len(st.Ranges) == 0 {
			return fmt.Errorf("there are %d ranges, and an error %q", len(st.Ranges), st.RangesError)
		}
		for _, desc := range st.Ranges {
			for _, m := range desc.Replicas {
				if m.Learner || !running[m.NodeId] {
					return fmt.Errorf("range %d has the replicas %v", desc.RangeId, desc.Replicas)
				}
			}
			if len(desc.Replicas) != 3 {
				return fmt.Errorf("range %d has %d replicas", desc.RangeId, len(desc.Replicas))
			}
		}
		return nil
	})
}

// leader waits until all nodes agree on who leads the first range, and returns the index
// of that node.
func (c *testCluster) leader() int {
	c.t.Helper()
	var index int
	eventually(c.t, "a leader that all nodes know", func() error {
		var leader int32
		for _, n := range c.running() {
			r := n.store.Replica(1)
			if r == nil {
				return fmt.Errorf("node %d has no replica", n.NodeID())
			}
			l := r.LeaderNode()
			if l == 0 || leader != 0 && l != leader {
				return fmt.Errorf("node %d says %d leads, and another says %d", n.NodeID(), l, leader)
			}
			leader = l
		}
		index = slices.IndexFunc(c.nodes, func(n *Node) bool { return n != nil && int32(n.NodeID()) == leader })
		if index < 0 {
			return fmt.Errorf("node %d leads, but is down", leader)
		}
		return nil
	})
	return index
}

func eventually(t *testing.T, what string, f func() error) {
	t.Helper()
	var err error
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if err = f(); err == nil {
			return
		}
	}
	t.Fatalf("%s: %v", what, err)
}

func dialNode(t *testing.T, addr string) pb.InternalClient {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return pb.NewInternalClient(conn)
}

func put(key, value string) *pb.RequestUnion {
	return &pb.RequestUnion{Value: &pb.RequestUnion_Put{Put: &pb.PutRequest{
		Key: []byte(key), Value: &pb.Value{RawBytes: []byte(value)}}}}
}

func get(key string) *pb.RequestUnion {
	return &pb.RequestUnion{Value: &pb.RequestUnion_Get{Get: &pb.GetRequest{Key: []byte(key)}}}
}

// batch has a random node execute requests, and tries others until it works.
func (c *testCluster) batch(reqs ...*pb.RequestUnion) (*pb.BatchResponse, error) {
	var err error
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		c.mu.Lock()
		client := c.clients[rand.IntN(len(c.clients))]
		c.mu.Unlock()
		resp, rerr := client.Batch(ctx, &pb.BatchRequest{Requests: reqs})
		cancel()
		if rerr == nil && resp.Error == nil {
			return resp, nil
		}
		err = rerr
		if rerr == nil {
			err = errors.New(resp.Error.Message)
		}
	}
	return nil, err
}

func (c *testCluster) write(key, value string) {
	if _, err := c.batch(put(key, value)); err != nil {
		c.t.Errorf("write %q was never acknowledged: %v", key, err)
	}
}

func (c *testCluster) read(key string) string {
	c.t.Helper()
	resp, err := c.batch(get(key))
	if err != nil {
		c.t.Fatalf("read %q never succeeded: %v", key, err)
	}
	return string(resp.Responses[0].GetGet().GetValue().GetRawBytes())
}

// replicatedState returns everything in n's engine that Raft is responsible for
// keeping identical across nodes.
func replicatedState(t *testing.T, n *Node) map[string]string {
	t.Helper()
	iter, err := n.engine.NewIterator()
	if err != nil {
		t.Fatal(err)
	}
	defer iter.Close()
	state := make(map[string]string)
	for _, part := range (keys.Span{}).Engine() {
		for ok := iter.Seek(part.Start); ok && part.Contains(iter.Key()); ok = iter.Next() {
			state[string(iter.Key())] = string(iter.Value())
		}
	}
	return state
}

// waitForIdenticalState waits until every running node holds the same replicated
// state, compared byte for byte.
func (c *testCluster) waitForIdenticalState() {
	c.t.Helper()
	eventually(c.t, "the same state on all nodes", func() error {
		nodes := c.running()
		first := replicatedState(c.t, nodes[0])
		for _, n := range nodes[1:] {
			if other := replicatedState(c.t, n); !maps.Equal(first, other) {
				return fmt.Errorf("nodes %d and %d differ, with %d and %d entries", nodes[0].NodeID(), n.NodeID(), len(first), len(other))
			}
		}
		return nil
	})
}
