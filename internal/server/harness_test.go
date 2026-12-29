package server

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// freeAddr returns a concrete, currently-free loopback address. The nodes of a cluster
// need real addresses before they start, to tell each other, and to be found again
// after a restart.
func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// testCluster is a cluster of nodes as in production, down to the network and the disk.
// They can be stopped, and restarted on the same address and data directory.
type testCluster struct {
	t             *testing.T
	maxRangeBytes int64
	addrs         []string
	dirs          []string
	nodes         []*Node // nil while stopped
	clients       []pb.InternalClient
}

// newTestCluster starts n nodes. Ranges larger than maxRangeBytes are split; 0 stands for
// the default.
func newTestCluster(t *testing.T, n int, maxRangeBytes int64) *testCluster {
	t.Helper()
	c := &testCluster{t: t, maxRangeBytes: maxRangeBytes, nodes: make([]*Node, n)}
	for range n {
		addr := freeAddr(t)
		c.addrs = append(c.addrs, addr)
		c.dirs = append(c.dirs, t.TempDir())
		c.clients = append(c.clients, dialNode(t, addr))
	}
	t.Cleanup(func() {
		for i := range c.nodes {
			c.stop(i)
		}
	})
	for i := range n {
		c.start(i)
	}
	return c
}

func (c *testCluster) start(i int) {
	c.t.Helper()
	cfg := NodeConfig{Addr: c.addrs[i], DataDir: c.dirs[i], Peers: c.addrs, MaxRangeBytes: c.maxRangeBytes}
	if i > 0 {
		cfg.JoinAddrs = []string{c.addrs[0]}
	}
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

// leader waits until all nodes agree on who leads the first range, and returns the index
// of that node.
func (c *testCluster) leader() int {
	c.t.Helper()
	var index int
	eventually(c.t, "a leader that all nodes know", func() error {
		var leader int32
		for _, n := range c.running() {
			r := n.Store().Replica(1)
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
		resp, rerr := c.clients[rand.IntN(len(c.clients))].Batch(ctx, &pb.BatchRequest{Requests: reqs})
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
	iter, err := n.Engine().NewIterator()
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
