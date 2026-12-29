package kvserver

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/raft"
	"google.golang.org/protobuf/proto"
)

// A proposal that loses the race with a leadership change is never appended to
// any log. It must not be acknowledged on the strength of a different command,
// proposed by the new leader, being applied here.
func TestProposalLostToNewLeaderIsNotAcknowledged(t *testing.T) {
	r := newTestReplica(t, 1, []uint64{1, 2, 3}, &testTransport{replicas: map[uint64]*Replica{}})
	r.leadID.Store(1) // the cached view has not yet noticed the leadership change
	r.Start()
	t.Cleanup(r.Stop)

	command := func(key string) []byte {
		data, err := proto.Marshal(&pb.BatchRequest{
			Header: &pb.Header{Timestamp: &pb.Timestamp{WallTime: 1}},
			Requests: []*pb.RequestUnion{{Value: &pb.RequestUnion_Put{
				Put: &pb.PutRequest{Key: []byte(key), Value: &pb.Value{RawBytes: []byte("v")}}}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return data
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- r.Propose(ctx, command("lost")) }()
	time.Sleep(50 * time.Millisecond) // let the loop consume the proposal first

	r.Step(raft.Message{Type: raft.MsgApp, From: 2, To: 1, Term: 5, Commit: 1,
		Entries: []raft.Entry{{Term: 5, Index: 1, Data: command("from-new-leader")}}})

	if err := <-result; err == nil {
		t.Fatal("Propose reported success for a command that was never replicated")
	}
}

// A leader cut off from its group still believes it leads until CheckQuorum
// notices. Meanwhile the others may elect a successor and accept writes, so it
// must not serve reads in that window.
func TestPartitionedLeaderDoesNotServeReads(t *testing.T) {
	tr := newGatedTransport()
	for id := uint64(1); id <= 3; id++ {
		r := newReplicaWithDir(t, id, []uint64{1, 2, 3}, t.TempDir(), tr)
		r.Start()
		t.Cleanup(r.Stop)
	}
	leader := waitForLeader(t, tr, 5*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := leader.ReadBarrier(ctx); err != nil {
		t.Fatalf("healthy leader refused a read: %v", err)
	}

	tr.partition(leader.id)
	if leader.Lead() != leader.id {
		t.Skip("leadership moved before the partition took effect")
	}
	if err := leader.ReadBarrier(ctx); err != ErrNotLeader {
		t.Fatalf("partitioned leader answered a read barrier with %v, want ErrNotLeader", err)
	}
}

// A command that is rejected halfway must leave nothing behind, and must not
// stop the replica from applying what follows.
func TestRejectedCommandLeavesNoPartialWrites(t *testing.T) {
	r := newTestReplica(t, 1, []uint64{1}, &testTransport{replicas: map[uint64]*Replica{}})
	r.Start()
	t.Cleanup(r.Stop)
	waitLeaderSingle(t, r)

	data, err := proto.Marshal(&pb.BatchRequest{
		Header: &pb.Header{Timestamp: &pb.Timestamp{WallTime: 1}},
		Requests: []*pb.RequestUnion{
			{Value: &pb.RequestUnion_Put{Put: &pb.PutRequest{Key: []byte("half"), Value: &pb.Value{RawBytes: []byte("v")}}}},
			{}, // no request type set: rejected
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var rejected *RequestError
	if err := r.Propose(ctx, data); !errors.As(err, &rejected) {
		t.Fatalf("Propose returned %v, want a RequestError", err)
	}
	if replicaHasValue(r, []byte("half"), []byte("v")) {
		t.Error("the first write of a rejected command was applied")
	}
	proposePut(t, r, []byte("next"), []byte("v"))
	if !replicaHasValue(r, []byte("next"), []byte("v")) {
		t.Error("the command after a rejected one was not applied")
	}
}
