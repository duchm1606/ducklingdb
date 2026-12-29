package server

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/kv/kvserver"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
)

func TestStopperRunAndStop(t *testing.T) {
	s := NewStopper()

	var count atomic.Int32
	for range 3 {
		s.RunWorker(func() {
			<-s.ShouldStop()
			count.Add(1)
		})
	}

	time.Sleep(10 * time.Millisecond)
	s.Stop()

	if got := count.Load(); got != 3 {
		t.Fatalf("expected 3 workers to finish, got %d", got)
	}
}

func TestStopperRunAfterStop(t *testing.T) {
	s := NewStopper()
	s.Stop()

	var ran atomic.Bool
	s.RunWorker(func() {
		ran.Store(true)
	})

	time.Sleep(10 * time.Millisecond)
	if ran.Load() {
		t.Fatal("worker should not run after stopper is stopped")
	}
}

// startNode runs a node until the end of the test.
func startNode(t *testing.T, cfg NodeConfig) *Node {
	t.Helper()
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	n.Start()
	t.Cleanup(n.Stop)
	return n
}

// A batch that both reads and writes goes through the Raft log. The answers must
// still be those of the reads in it, at their place in the batch.
func TestMixedBatchReturnsWhatItRead(t *testing.T) {
	n := startNode(t, NodeConfig{Addr: "127.0.0.1:0", DataDir: t.TempDir()})
	client := dialNode(t, n.RPCAddr())
	for _, step := range []struct{ write, before, after string }{{"one", "", "one"}, {"two", "one", "two"}} {
		resp, err := client.Batch(context.Background(), &pb.BatchRequest{
			Requests: []*pb.RequestUnion{get("k"), put("k", step.write), get("k")}})
		if err != nil || resp.Error != nil {
			t.Fatalf("mixed batch: %v, %v", err, resp.GetError())
		}
		before := string(resp.Responses[0].GetGet().GetValue().GetRawBytes())
		after := string(resp.Responses[2].GetGet().GetValue().GetRawBytes())
		if before != step.before || after != step.after {
			t.Errorf("read %q before and %q after writing %q, want %q and %q", before, after, step.write, step.before, step.after)
		}
	}
}

// What is wrong with a request is said in the response. Errors of the RPC are about not
// getting one.
func TestRequestErrorIsPartOfTheResponse(t *testing.T) {
	n := startNode(t, NodeConfig{Addr: "127.0.0.1:0", DataDir: t.TempDir()})
	resp, err := dialNode(t, n.RPCAddr()).Batch(context.Background(), &pb.BatchRequest{Requests: []*pb.RequestUnion{put("", "v")}})
	if err != nil || resp.Error == nil {
		t.Fatalf("a write to the empty key returned %v, %v; want an error in the response", resp, err)
	}
}

// The engine is closed when the node has stopped, so nothing must use it any more.
func TestStoppedNodeRefusesWork(t *testing.T) {
	n, err := NewNode(NodeConfig{Addr: "127.0.0.1:0", DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	n.Start()
	defer n.Stop()
	var r *kvserver.Replica
	eventually(t, "a leader", func() error {
		if r = n.store.Replica(1); r == nil || r.LeaderTerm() == 0 {
			return errors.New("not yet")
		}
		return nil
	})
	n.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if resp, err := r.Send(ctx, &pb.BatchRequest{Requests: []*pb.RequestUnion{put("k", "v")}}); err == nil || ctx.Err() != nil {
		t.Errorf("a write on a stopped node returned %v, %v; want to be refused at once", resp, err)
	}
}
