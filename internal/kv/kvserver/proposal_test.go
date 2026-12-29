package kvserver

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/raft"
	"github.com/duchm1606/ducklingdb/internal/storage/mvcc"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
	"google.golang.org/protobuf/proto"
)

// A proposal that loses the race with a leadership change is never appended to
// any log. It must not be acknowledged on the strength of a different command,
// proposed by the new leader, being applied here.
func TestProposalLostToNewLeaderIsNotAcknowledged(t *testing.T) {
	r := newTestReplica(t, 1, []uint64{1, 2, 3}, &testTransport{replicas: map[uint64]*Replica{}})
	// This replica believes it leads, not having noticed yet that it no longer does.
	l := newLeadership(r.ctx, 1, r.clock.Now())
	l.becomeReady()
	r.leading.Store(l)
	r.Start()
	t.Cleanup(r.Stop)

	result := make(chan error, 1)
	go func() {
		_, err := send(t, r, put("lost", "v"))
		result <- err
	}()
	time.Sleep(50 * time.Millisecond) // let the loop consume the proposal first

	data, err := proto.Marshal(&pb.Command{Now: pb.FromHLC(r.clock.Now()), Batch: &pb.BatchRequest{
		Header:   &pb.Header{Timestamp: pb.FromHLC(r.clock.Now())},
		Requests: []*pb.RequestUnion{put("from-new-leader", "v")}}})
	if err != nil {
		t.Fatal(err)
	}
	r.Step(raft.Message{Type: raft.MsgApp, From: 2, To: 1, Term: 5, Commit: 1,
		Entries: []raft.Entry{{Term: 5, Index: 1, Data: data}}})

	if err := <-result; err == nil {
		t.Fatal("success was reported for a command that was never replicated")
	}
}

// Until a new leader has applied everything its predecessors committed, it does not
// know what has become of a transaction. If it told a coordinator repeating a commit
// that the transaction is dead, when the record of its commit is merely waiting to be
// applied, the coordinator would run the transaction a second time.
func TestNewLeaderGivesNoVerdictBeforeItHasCaughtUp(t *testing.T) {
	r := newTestReplica(t, 1, []uint64{1, 2, 3}, &testTransport{replicas: map[uint64]*Replica{}})
	r.leading.Store(newLeadership(r.ctx, 1, r.clock.Now())) // nothing of this term is applied
	txn := begin(r, 1)
	txn.ActiveSince = &pb.Timestamp{WallTime: 1} // so old that it looks dead without a record
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	resp, err := r.Send(ctx, &pb.BatchRequest{Header: &pb.Header{Txn: txn}, Requests: []*pb.RequestUnion{commit()}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v, %v; want no answer yet", resp, err)
	}
}

// Commands that arrive together are applied together. Each must still see the effects
// of those before it, and one that fails must leave nothing behind.
func TestCommandsAppliedTogetherStaySeparate(t *testing.T) {
	r := newTestReplica(t, 1, []uint64{1, 2, 3}, &testTransport{replicas: map[uint64]*Replica{}})
	r.Start()
	t.Cleanup(r.Stop)
	var entries []raft.Entry
	for i, cmd := range []struct {
		at   int64
		reqs []*pb.RequestUnion
	}{
		{10, []*pb.RequestUnion{put("a", "first")}},
		{5, []*pb.RequestUnion{put("b", "partial"), put("a", "too old")}},
		{20, []*pb.RequestUnion{put("a", "second"), put("c", "third")}},
	} {
		data, err := proto.Marshal(&pb.Command{Batch: &pb.BatchRequest{
			Header: &pb.Header{Timestamp: &pb.Timestamp{WallTime: cmd.at}}, Requests: cmd.reqs}})
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, raft.Entry{Term: 1, Index: uint64(i + 1), Data: data})
	}
	r.Step(raft.Message{Type: raft.MsgApp, From: 2, To: 1, Term: 1, Commit: 3, Entries: entries})
	for deadline := time.Now().Add(5 * time.Second); r.AppliedIndex() < 3; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the commands were not applied")
		}
	}
	kvs, err := mvcc.MVCCScan(r.engine, []byte("a"), nil, hlc.Timestamp{WallTime: 100}, mvcc.ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var got string
	for _, kv := range kvs {
		got += fmt.Sprintf("%s=%s ", kv.Key, kv.Value)
	}
	if want := "a=second c=third "; got != want {
		t.Errorf("state is %q, want %q", got, want)
	}
}

// Messages that arrive together are handled together, here a snapshot and the entries
// that follow it.
func TestSnapshotAndNextEntriesArriveTogether(t *testing.T) {
	leader, _ := newLeader(t)
	proposePut(t, leader, []byte("a"), []byte("from the snapshot"))
	if _, err := leader.CreateSnapshot(); err != nil {
		t.Fatal(err)
	}
	snap, err := leader.storage.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	last := snap.Metadata
	data, err := proto.Marshal(&pb.Command{Batch: &pb.BatchRequest{
		Header: &pb.Header{Timestamp: pb.FromHLC(leader.clock.Now())}, Requests: []*pb.RequestUnion{put("b", "from the log")}}})
	if err != nil {
		t.Fatal(err)
	}

	r := newTestReplica(t, 2, []uint64{1, 2, 3}, &testTransport{replicas: map[uint64]*Replica{}})
	r.Step(raft.Message{Type: raft.MsgSnap, From: 1, To: 2, Term: last.Term, Snapshot: snap})
	r.Step(raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: last.Term, Index: last.Index, LogTerm: last.Term,
		Commit: last.Index + 1, Entries: []raft.Entry{{Term: last.Term, Index: last.Index + 1, Data: data}}})
	r.Start()
	t.Cleanup(r.Stop)
	for deadline := time.Now().Add(5 * time.Second); r.AppliedIndex() < last.Index+1; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("applied up to %d, want %d", r.AppliedIndex(), last.Index+1)
		}
	}
	for key, want := range map[string]string{"a": "from the snapshot", "b": "from the log"} {
		if got, err := mvcc.MVCCGet(r.engine, []byte(key), leader.clock.Now(), mvcc.ReadOptions{}); err != nil || string(got) != want {
			t.Errorf("%s = %q, %v; want %q", key, got, err, want)
		}
	}
	if applied, err := r.storage.LoadApplied(); err != nil || applied != last.Index+1 {
		t.Errorf("the disk says %d is applied (%v), want %d", applied, err, last.Index+1)
	}
	if first, _ := r.storage.FirstIndex(); first != last.Index+1 {
		t.Errorf("the log starts at %d, want %d", first, last.Index+1)
	}
}

// A deposed leader's command can be left at an index the new leader's log has not
// reached. The proposer must learn that it is lost without waiting for that.
func TestOverwrittenProposalFailsBeforeItsIndexIsReached(t *testing.T) {
	tr := newGatedTransport()
	for id := uint64(1); id <= 3; id++ {
		r := newReplicaWithDir(t, id, []uint64{1, 2, 3}, t.TempDir(), tr)
		r.Start()
		t.Cleanup(r.Stop)
	}
	old := waitForLeader(t, tr, 5*time.Second)
	proposePut(t, old, []byte("before"), []byte("v"))

	tr.partition(old.id)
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
	for deadline := time.Now().Add(5 * time.Second); currentLeader(tr) == nil; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no new leader")
		}
	}
	tr.heal(old.id)
	for range n {
		if err := <-results; !errors.Is(err, ErrNotLeader) {
			t.Errorf("got %v, want ErrNotLeader: the command had no effect and never will", err)
		}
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

	resp, err := send(t, r, put("half", "v"), &pb.RequestUnion{}) // the second has no type set
	if err != nil || resp.Error == nil {
		t.Fatalf("got %v, %v; want the batch to be rejected", resp, err)
	}
	if replicaHasValue(r, []byte("half"), []byte("v")) {
		t.Error("the first write of a rejected command was applied")
	}
	proposePut(t, r, []byte("next"), []byte("v"))
	if !replicaHasValue(r, []byte("next"), []byte("v")) {
		t.Error("the command after a rejected one was not applied")
	}
}
