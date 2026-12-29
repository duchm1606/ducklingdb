package kvserver_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/kv/kvserver"
	"github.com/duchm1606/ducklingdb/internal/kv/kvtest"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/raft"
)

func testContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// A new replica only counts when it has the data. Until then the range works as if it was
// not there, no matter what happens to it.
func TestNewReplicaCountsWhenItHasTheData(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{})
	mustPut(t, leaderOf(c), "a", "before")
	added := c.AddNode()
	c.Filter(func(_, _ int32, m *pb.RaftMessage) bool { return raft.MessageType(m.Type) != raft.MsgSnap })
	must(t, leaderOf(c).AddLearner(testContext(t), added.ID))
	time.Sleep(300 * time.Millisecond) // more than an election timeout
	if err := leaderOf(c).Promote(testContext(t), added.ID); !errors.Is(err, kvserver.ErrNotReady) {
		t.Fatalf("Promote returned %v for a replica without data", err)
	}
	mustPut(t, leaderOf(c), "b", "meanwhile")

	c.Filter(nil)
	kvtest.Eventually(t, "promotion", func() error { return leaderOf(c).Promote(testContext(t), added.ID) })
	for key, want := range map[string]string{"a": "before", "b": "meanwhile"} {
		waitStored(t, added, key, want)
	}
	// Now it takes both.
	c.Partition(added.ID)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	n := c.Node(1)
	if resp, err := n.Store.Replica(1).Send(ctx, &pb.BatchRequest{Requests: []*pb.RequestUnion{put("c", "v")}}); err == nil {
		t.Errorf("a write without the second voter returned %v", resp)
	}
}

// All replicas move to other nodes, step by step. Then the nodes that had them at first
// are of no use to anyone.
func TestRangeMovesToOtherNodes(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3})
	mustPut(t, leaderOf(c), "a", "v")
	for from := int32(1); from <= 3; from++ {
		c.MoveReplica(1, from, c.AddNode().ID)
	}
	for id := int32(1); id <= 3; id++ {
		c.Stop(id)
	}
	mustPut(t, leaderOf(c), "b", "v")
	for id := int32(4); id <= 6; id++ {
		n := c.Restart(id) // which has to know the members from its disk
		waitStored(t, n, "a", "v")
		waitStored(t, n, "b", "v")
	}
	mustPut(t, leaderOf(c), "c", "v")
}

func TestImpossibleChangesOfMembersAreRefused(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3})
	c.AddNode()
	r := leaderOf(c)
	other := r.node.ID%3 + 1
	before := r.Descriptor().Generation
	for what, change := range map[string]func(*kvserver.Replica, context.Context) error{
		"add what is there":  func(r *kvserver.Replica, ctx context.Context) error { return r.AddLearner(ctx, other) },
		"promote a voter":    func(r *kvserver.Replica, ctx context.Context) error { return r.Promote(ctx, other) },
		"promote nobody":     func(r *kvserver.Replica, ctx context.Context) error { return r.Promote(ctx, 4) },
		"remove nobody":      func(r *kvserver.Replica, ctx context.Context) error { return r.RemoveReplica(ctx, 4) },
		"remove the leader":  func(r *kvserver.Replica, ctx context.Context) error { return r.RemoveReplica(ctx, r.LeaderNode()) },
		"transfer to nobody": func(r *kvserver.Replica, ctx context.Context) error { return r.TransferLeadership(ctx, 4) },
		"anything but as leader": func(_ *kvserver.Replica, ctx context.Context) error {
			return c.Node(other).Store.Replica(1).AddLearner(ctx, 4)
		},
		"transfer but not as leader": func(_ *kvserver.Replica, ctx context.Context) error {
			return c.Node(other).Store.Replica(1).TransferLeadership(ctx, other)
		},
	} {
		if err := change(r.Replica, testContext(t)); err == nil {
			t.Errorf("%s: no error", what)
		}
	}
	if desc := r.Descriptor(); desc.Generation != before {
		t.Errorf("the range has changed to %v", desc)
	}
}

// Changes that are asked for at the same time are made one after the other.
func TestConcurrentChangesOfMembers(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3})
	for range 4 {
		c.AddNode()
	}
	r := leaderOf(c)
	var wg sync.WaitGroup
	for id := int32(4); id <= 7; id++ {
		wg.Go(func() {
			if err := r.AddLearner(testContext(t), id); err != nil {
				t.Errorf("add node %d: %v", id, err)
			}
			kvtest.Eventually(t, "promotion", func() error { return r.Promote(testContext(t), id) })
		})
	}
	wg.Wait()
	ids := make(map[uint64]bool)
	for _, m := range r.Descriptor().Replicas {
		ids[m.ReplicaId] = true
	}
	if len(ids) != 7 {
		t.Errorf("the members are %v, want 7 different ones", r.Descriptor().Replicas)
	}
	for _, m := range r.Descriptor().Replicas {
		c.MoveLeader(1, m.NodeId) // so that each has shown that it knows the others
		mustPut(t, leaderOf(c), fmt.Sprint("written on ", m.NodeId), "v")
	}
	waitSameState(t, c)
}

// A replica that was removed and deleted does not come back, whatever arrives late. Only a
// new one takes its place, which has a new ID.
func TestDeletedReplicaStaysAway(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 4})
	c.MoveLeader(1, 1)
	r := leaderOf(c)
	mustPut(t, r, "a", "v")
	waitStored(t, c.Node(2), "a", "v")

	c.Partition(2)
	must(t, r.RemoveReplica(testContext(t), 2))
	n := c.Node(2)
	old := n.Store.Replica(1)
	must(t, n.Store.Remove(old))
	if got := stored(n, "a"); got == "v" || n.Store.Replica(1) != nil {
		t.Fatalf("after the deletion the node has a=%q", got)
	}
	var answers []*pb.RaftMessage
	c.Filter(func(from, _ int32, m *pb.RaftMessage) bool {
		if from == 2 {
			answers = append(answers, m)
		}
		return true
	})
	c.Heal(2)
	late := func(mt raft.MessageType) *pb.RaftMessage {
		return &pb.RaftMessage{RangeId: 1, From: r.ID(), FromNode: 1, To: old.ID(), ToNode: 2, Term: r.LeaderTerm(),
			Type: uint32(mt), Index: 1000, LogTerm: 1}
	}
	n.Store.HandleRaftMessages([]*pb.RaftMessage{late(raft.MsgHeartbeat), late(raft.MsgApp), late(raft.MsgVote)})
	if len(answers) > 0 {
		t.Errorf("a replica that was deleted has answered %v", answers)
	}
	snapshot := func(yield func(*pb.SnapshotChunk, error) bool) {
		m := late(raft.MsgSnap)
		m.Snapshot = &pb.RaftSnapshotMetadata{Index: 1000, Term: 1}
		yield(&pb.SnapshotChunk{Message: m, Range: old.Descriptor()}, nil)
	}
	if err := n.Store.InstallSnapshot(testContext(t), snapshot); err == nil || n.Store.Replica(1) != nil {
		t.Errorf("a late snapshot has brought the replica back (%v)", err)
	}
	if n = c.Restart(2); n.Store.Replica(1) != nil {
		t.Error("the replica is back after a restart")
	}

	c.Filter(nil)
	must(t, leaderOf(c).AddLearner(testContext(t), 2))
	kvtest.Eventually(t, "promotion", func() error { return leaderOf(c).Promote(testContext(t), 2) })
	waitStored(t, n, "a", "v")
	if id := n.Store.Replica(1).ID(); id == old.ID() {
		t.Errorf("the new replica has the ID %d of the old one", id)
	}
}

// Another node may have got the address of one that is gone. It must not answer for it.
func TestMessagesForAnotherNodeAreIgnored(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3})
	n := c.AddNode()
	answered := make(chan *pb.RaftMessage, 100)
	c.Filter(func(from, _ int32, m *pb.RaftMessage) bool {
		if from == n.ID {
			answered <- m
		}
		return true
	})
	m := &pb.RaftMessage{RangeId: 1, From: 1, FromNode: 1, To: 2, ToNode: 2, Term: 100, Type: uint32(raft.MsgHeartbeat)}
	n.Store.HandleRaftMessages([]*pb.RaftMessage{m})
	if len(answered) > 0 {
		t.Errorf("node %d has answered %v", n.ID, <-answered)
	}
}

// A range is split while one of its members is a learner, which does not even exist yet.
func TestSplitWithALearner(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{})
	mustPut(t, leaderOf(c), "a", "v")
	mustPut(t, leaderOf(c), "x", "v")
	added := c.AddNode()
	c.Partition(added.ID)
	must(t, leaderOf(c).AddLearner(testContext(t), added.ID))
	c.Split("m", 2)
	c.Heal(added.ID)
	for id, key := range map[int64]string{1: "a", 2: "x"} {
		kvtest.Eventually(t, "promotion", func() error { return leaderOfRange(c, id).Promote(testContext(t), added.ID) })
		waitStored(t, added, key, "v")
	}
}

// A node was removed and is wanted again, but still has its old replica. That one must go
// first. It cannot turn into the new one, as others know it by another ID.
func TestNewReplicaWaitsForTheOldOneToGo(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3})
	c.MoveLeader(1, 1)
	r := leaderOf(c)
	c.Partition(2)
	must(t, r.RemoveReplica(testContext(t), 2))
	mustPut(t, r, "a", "v")
	must(t, r.AddLearner(testContext(t), 2))
	c.Heal(2)
	old, term := c.Node(2).Store.Replica(1), r.LeaderTerm()
	err := c.Node(2).Store.InstallSnapshot(testContext(t), func(yield func(*pb.SnapshotChunk, error) bool) {
		yield(&pb.SnapshotChunk{Range: r.Descriptor(), Message: &pb.RaftMessage{RangeId: 1, From: r.ID(), FromNode: 1,
			To: r.Descriptor().Replica(2).ReplicaId, ToNode: 2, Term: term, Type: uint32(raft.MsgSnap),
			Snapshot: &pb.RaftSnapshotMetadata{Index: 1000, Term: term}}}, nil)
	})
	if err == nil {
		t.Error("the old replica has taken a snapshot that is for the new one")
	}
	must(t, c.Node(2).Store.Remove(old))
	kvtest.Eventually(t, "promotion", func() error { return r.Promote(testContext(t), 2) })
	waitStored(t, c.Node(2), "a", "v")
}

// A member was away while others came and went. It learns who they are from a snapshot,
// and must be able to work with them.
func TestSnapshotTellsTheMembers(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3, LogRetention: logRetention})
	added := c.AddNode()
	c.MoveLeader(1, 1)
	c.Partition(2)
	c.MoveReplica(1, 3, added.ID)
	fill(t, leaderOf(c), "missed")
	c.Heal(2)
	kvtest.Eventually(t, "a snapshot", func() error {
		if c.Node(2).Snapshots.Load() == 0 {
			return errors.New("there was none")
		}
		return nil
	})
	c.MoveLeader(1, 2)
	c.Stop(1)
	mustPut(t, leaderOf(c), "a", "v") // which takes the new member
	waitStored(t, added, "a", "v")
}
