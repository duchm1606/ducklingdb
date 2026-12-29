package kvserver_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/kv/kvserver"
	"github.com/duchm1606/ducklingdb/internal/kv/kvtest"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/storage"
	"github.com/duchm1606/ducklingdb/internal/storage/lsm"
	"github.com/duchm1606/ducklingdb/internal/storage/mvcc"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
)

// leader is the replica that leads a range, on its node.
type leader struct {
	*kvserver.Replica
	node  *kvtest.Node
	clock *hlc.Clock
}

func leaderOf(c *kvtest.Cluster) leader { return leaderOfRange(c, 1) }

func leaderOfRange(c *kvtest.Cluster, rangeID int64) leader {
	n, r := c.Leader(rangeID)
	return leader{r, n, n.Clock}
}

// put returns a request to write value at key.
func put(key, value string) *pb.RequestUnion {
	return &pb.RequestUnion{Value: &pb.RequestUnion_Put{Put: &pb.PutRequest{
		Key: []byte(key), Value: &pb.Value{RawBytes: []byte(value)}}}}
}

func get(key string) *pb.RequestUnion {
	return &pb.RequestUnion{Value: &pb.RequestUnion_Get{Get: &pb.GetRequest{Key: []byte(key)}}}
}

func scan(start, end string) *pb.RequestUnion {
	return &pb.RequestUnion{Value: &pb.RequestUnion_Scan{Scan: &pb.ScanRequest{StartKey: []byte(start), EndKey: []byte(end)}}}
}

// send runs reqs on r as one batch without a transaction.
func send(t *testing.T, r leader, reqs ...*pb.RequestUnion) (*pb.BatchResponse, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return r.Send(ctx, &pb.BatchRequest{Requests: reqs})
}

func mustPut(t *testing.T, r leader, key, value string) {
	t.Helper()
	if resp, err := send(t, r, put(key, value)); err != nil || resp.Error != nil {
		t.Fatalf("put %s: %v, %v", key, err, resp.GetError())
	}
}

func newEngine(t *testing.T) storage.Engine {
	t.Helper()
	eng, err := lsm.OpenLSM(lsm.LSMOptions{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { eng.Close() })
	return eng
}

// write puts a value from any node, as often as it takes.
func write(t *testing.T, c *kvtest.Cluster, key, value string) {
	t.Helper()
	kvtest.Eventually(t, "write "+key, func() error {
		n, r := c.FindLeader(1)
		if r == nil {
			return errors.New("no leader")
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		resp, err := n.Batch(ctx, &pb.BatchRequest{Requests: []*pb.RequestUnion{put(key, value)}})
		if err == nil && resp.Error != nil {
			err = errors.New(resp.Error.Message)
		}
		return err
	})
}

// stored returns the newest value that a node has for key, whether or not it is allowed to
// say so.
func stored(n *kvtest.Node, key string) string {
	value, err := mvcc.MVCCGet(n.Engine, []byte(key), hlc.Timestamp{WallTime: 1 << 62}, mvcc.ReadOptions{})
	if err != nil {
		return "(" + err.Error() + ")"
	}
	return string(value)
}

func waitStored(t *testing.T, n *kvtest.Node, key, want string) {
	t.Helper()
	kvtest.Eventually(t, fmt.Sprintf("%s on node %d", key, n.ID), func() error {
		if got := stored(n, key); got != want {
			return fmt.Errorf("it is %q, want %q", got, want)
		}
		return nil
	})
}

// waitSameState waits until all nodes have the same in their engines for every range.
func waitSameState(t *testing.T, c *kvtest.Cluster) {
	t.Helper()
	state := func(n *kvtest.Node) (out []byte) {
		it, err := n.Engine.NewIterator()
		if err != nil {
			t.Fatal(err)
		}
		defer it.Close()
		for _, part := range (keys.Span{}).Engine() {
			for ok := it.Seek(part.Start); ok && part.Contains(it.Key()); ok = it.Next() {
				out = fmt.Appendf(out, "%q=%q\n", it.Key(), it.Value())
			}
		}
		return out
	}
	kvtest.Eventually(t, "the same state everywhere", func() error {
		first := state(c.Node(1))
		for _, n := range c.Nodes()[1:] {
			if other := state(n); !bytes.Equal(first, other) {
				return fmt.Errorf("node 1 has\n%.2000snode %d has\n%.2000s", first, n.ID, other)
			}
		}
		return nil
	})
}

func TestWritesReachEveryReplica(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3})
	mustPut(t, leaderOf(c), "k", "v")
	for _, n := range c.Nodes() {
		waitStored(t, n, "k", "v")
	}
}

// A deposed leader's command can be left at an index the new leader's log has not
// reached. The proposer must learn that it is lost without waiting for that.
func TestOverwrittenProposalFailsBeforeItsIndexIsReached(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3})
	old := leaderOf(c)
	mustPut(t, old, "before", "v")

	c.Partition(old.node.ID)
	const n = 5 // so that the last ones lie well beyond the next leader's first entry
	results := make(chan error, n)
	for i := range n {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, err := old.Send(ctx, &pb.BatchRequest{Requests: []*pb.RequestUnion{put(fmt.Sprint("lost", i), "v")}})
			results <- err
		}()
	}
	c.Leader(1)
	c.Heal(old.node.ID)
	for range n {
		if err := <-results; !errors.Is(err, kvserver.ErrNotLeader) {
			t.Errorf("got %v, want ErrNotLeader: the command had no effect and never will", err)
		}
	}
}

// A leader cut off from its group still believes it leads until CheckQuorum
// notices. Meanwhile the others may elect a successor and accept writes, so it
// must not serve reads in that window.
func TestPartitionedLeaderDoesNotServeReads(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3})
	r := leaderOf(c)
	mustPut(t, r, "k", "v")
	wantGet(t, r, "k", "v")
	c.Partition(r.node.ID)
	if resp, err := send(t, r, get("k")); !errors.Is(err, kvserver.ErrNotLeader) {
		t.Fatalf("a partitioned leader answered a read with %v, %v, want ErrNotLeader", resp, err)
	}
}

// A command that is rejected halfway must leave nothing behind, and must not
// stop the replica from applying what follows.
func TestRejectedCommandLeavesNoPartialWrites(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{})
	r := leaderOf(c)
	unknown := &pb.RequestUnion{Value: &pb.RequestUnion_HeartbeatTxn{}} // there is no transaction
	if resp, err := send(t, r, put("half", "v"), unknown); err != nil || resp.Error == nil {
		t.Fatalf("got %v, %v; want the batch to be rejected", resp, err)
	}
	mustPut(t, r, "next", "v")
	wantGet(t, r, "half", "")
	wantGet(t, r, "next", "v")
}
