package kvserver

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/raft"
	"github.com/duchm1606/ducklingdb/internal/storage/lsm"
	"github.com/duchm1606/ducklingdb/internal/storage/mvcc"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
	"google.golang.org/protobuf/proto"
)

// These tests play the part of the other members of a group, to send what a real one
// would only send if everything happened at just the right moment.

// silence is a Transport that does not deliver anything.
type silence struct{}

func (silence) Send(int32, []*pb.RaftMessage) {}

func (silence) SendSnapshot(context.Context, int32, iter.Seq2[*pb.SnapshotChunk, error]) error {
	return errors.New("nobody is there")
}

// newLoneStore returns the store of node 1 in a cluster of three, of which the others do
// not exist. Its log starts after index 1 of term 1, as that of any new range.
func newLoneStore(t *testing.T) *Store {
	t.Helper()
	eng, err := lsm.OpenLSM(lsm.LSMOptions{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { eng.Close() })
	b := eng.NewBatch()
	if err := errors.Join(Bootstrap(b, 1, 1, 2, 3), b.Commit()); err != nil {
		t.Fatal(err)
	}
	return NewStore(StoreConfig{NodeID: 1, Engine: eng, Transport: silence{},
		Clock: hlc.NewClock(hlc.SystemWallClock(), 500*time.Millisecond)})
}

// start brings s up and returns its replica of the first range.
func start(t *testing.T, s *Store) *Replica {
	t.Helper()
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Stop)
	return s.Replica(1)
}

// appendEntries delivers entries that follow on the start of the log, as committed, from
// node 2 as the leader of a term.
func appendEntries(s *Store, term uint64, commands ...[]byte) {
	m := raft.Message{Type: raft.MsgApp, From: 2, To: 1, Term: term, Index: 1, LogTerm: 1, Commit: 1 + uint64(len(commands))}
	for i, data := range commands {
		m.Entries = append(m.Entries, raft.Entry{Term: term, Index: uint64(i) + 2, Data: data})
	}
	pm := raftMessageToProto(m)
	pm.RangeId, pm.FromNode, pm.ToNode = 1, 2, 1
	s.HandleRaftMessages([]*pb.RaftMessage{pm})
}

func encodeCommand(t *testing.T, at hlc.Timestamp, reqs ...*pb.RequestUnion) []byte {
	t.Helper()
	data, err := proto.Marshal(&pb.Command{Now: pb.FromHLC(at), Batch: &pb.BatchRequest{
		Header: &pb.Header{Timestamp: pb.FromHLC(at)}, Requests: reqs}})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func putRequest(key, value string) *pb.RequestUnion {
	return &pb.RequestUnion{Value: &pb.RequestUnion_Put{Put: &pb.PutRequest{
		Key: []byte(key), Value: &pb.Value{RawBytes: []byte(value)}}}}
}

// An entry this replica cannot decode has been applied by its peers. Skipping it
// would leave the replica silently different from them, so it must stop, and must not
// record the entry as applied.
func TestUndecodableEntryHaltsReplica(t *testing.T) {
	s := newLoneStore(t)
	r := start(t, s)
	appendEntries(s, 5, []byte{0x00, 0x01, 0x02})
	select {
	case <-r.ctx.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("the replica went on after an entry it could not decode")
	}
	s.Stop()
	stored, err := raft.OpenLogStorage(s.Engine, raftPrefix(1))
	if err != nil {
		t.Fatal(err)
	}
	if applied, err := stored.LoadApplied(); err != nil || applied != 1 {
		t.Errorf("applied index = %d, %v; want 1", applied, err)
	}
}

// A proposal that loses the race with a leadership change is never appended to
// any log. It must not be acknowledged on the strength of a different command,
// proposed by the new leader, being applied here.
func TestProposalLostToNewLeaderIsNotAcknowledged(t *testing.T) {
	s := newLoneStore(t)
	r := start(t, s)
	// This replica believes it leads, not having noticed yet that it no longer does.
	l := newLeadership(r.ctx, 1, s.Clock.Now())
	l.becomeReady()
	r.leading.Store(l)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := r.Send(ctx, &pb.BatchRequest{Requests: []*pb.RequestUnion{putRequest("lost", "v")}})
		result <- err
	}()
	time.Sleep(50 * time.Millisecond) // let the loop consume the proposal first
	appendEntries(s, 5, encodeCommand(t, s.Clock.Now(), putRequest("from-new-leader", "v")))
	if err := <-result; err == nil {
		t.Fatal("success was reported for a command that was never replicated")
	}
}

// Until a new leader has applied everything its predecessors committed, it does not
// know what has become of a transaction. If it told a coordinator repeating a commit
// that the transaction is dead, when the record of its commit is merely waiting to be
// applied, the coordinator would run the transaction a second time.
func TestNewLeaderGivesNoVerdictBeforeItHasCaughtUp(t *testing.T) {
	s := newLoneStore(t)
	r, err := newReplica(s, mustLoad(t, s), 1)
	if err != nil {
		t.Fatal(err)
	}
	r.leading.Store(newLeadership(r.ctx, 1, s.Clock.Now())) // nothing of this term is applied
	now := pb.FromHLC(s.Clock.Now())
	txn := &pb.TxnMeta{Id: make([]byte, 16), Anchor: []byte("k"), ReadTimestamp: now, WriteTimestamp: now,
		ActiveSince: &pb.Timestamp{WallTime: 1}} // so old that it looks dead without a record
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	resp, err := r.Send(ctx, &pb.BatchRequest{Header: &pb.Header{Txn: txn}, Requests: []*pb.RequestUnion{
		{Value: &pb.RequestUnion_EndTxn{EndTxn: &pb.EndTxnRequest{Commit: true}}}}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v, %v; want no answer yet", resp, err)
	}
}

func mustLoad(t *testing.T, s *Store) *pb.RangeDescriptor {
	t.Helper()
	desc, err := loadDescriptor(s.Engine, 1)
	if err != nil {
		t.Fatal(err)
	}
	return desc
}

// Commands that arrive together are applied together. Each must still see the effects
// of those before it, and one that fails must leave nothing behind. That includes a
// split: from there on, the range has fewer keys.
func TestCommandsAppliedTogetherStaySeparate(t *testing.T) {
	s := newLoneStore(t)
	r := start(t, s)
	split := func(key string, newRangeID int64) []byte {
		left := proto.CloneOf(r.Descriptor())
		left.Generation++
		right := proto.CloneOf(left)
		right.RangeId, right.StartKey, left.EndKey = newRangeID, []byte(key), []byte(key)
		data, err := proto.Marshal(&pb.Command{Change: &pb.DescriptorChange{Range: left, SplitOff: right}})
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	at := func(wall int64) hlc.Timestamp { return hlc.Timestamp{WallTime: wall} }
	appendEntries(s, 1,
		encodeCommand(t, at(10), putRequest("a", "first"), putRequest("x", "before the split")),
		encodeCommand(t, at(5), putRequest("b", "partial"), putRequest("a", "too old")),
		split("m", 2),
		encodeCommand(t, at(20), putRequest("c", "partial"), putRequest("y", "after the split")),
		split("k", 3), // was meant for the range before the first split, so it does not count
		encodeCommand(t, at(30), putRequest("a", "second"), putRequest("d", "third")))
	for deadline := time.Now().Add(5 * time.Second); r.Descriptor().Generation == 1; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the commands were not applied")
		}
	}
	kvs, _, err := mvcc.MVCCScan(s.Engine, []byte("a"), nil, at(100), mvcc.ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var got string
	for _, kv := range kvs {
		got += fmt.Sprintf("%s=%s ", kv.Key, kv.Value)
	}
	if want := "a=second d=third x=before the split "; got != want {
		t.Errorf("state is %q, want %q", got, want)
	}
	if r := s.Replica(3); r != nil {
		t.Errorf("there is a third range, %v", r.Descriptor())
	}
	for id, want := range map[int64]keys.Span{1: {End: []byte("m")}, 2: {Start: []byte("m")}} {
		if r := s.Replica(id); r == nil || string(r.Descriptor().StartKey) != string(want.Start) || string(r.Descriptor().EndKey) != string(want.End) {
			t.Errorf("range %d is %v, want one with [%q, %q)", id, r, want.Start, want.End)
		}
	}
}

// A replica of a new range that has never heard of the range must not take part in it
// before it has its state.
func TestUnknownRangeGetsNoVote(t *testing.T) {
	s := newLoneStore(t)
	sent := make(chan *pb.RaftMessage, 10)
	s.Transport = recorder{sent: sent}
	start(t, s)
	s.HandleRaftMessages([]*pb.RaftMessage{
		{RangeId: 7, FromNode: 2, ToNode: 1, From: 2, To: 1, Term: 9, Type: uint32(raft.MsgVote), Index: 100, LogTerm: 9},
		{RangeId: 7, FromNode: 2, ToNode: 1, From: 2, To: 1, Term: 9, Type: uint32(raft.MsgApp), Index: 100, LogTerm: 9},
	})
	for {
		var m *pb.RaftMessage
		select {
		case m = <-sent:
		case <-time.After(5 * time.Second):
			t.Fatal("no answer")
		}
		if m.RangeId != 7 {
			continue
		}
		if raft.MessageType(m.Type) != raft.MsgAppResp || !m.Reject || m.RejectHint != 0 {
			t.Fatalf("answered with %v, want a rejection of the entries that asks for the first", m)
		}
		return
	}
}

type recorder struct {
	silence
	sent chan *pb.RaftMessage
}

func (r recorder) Send(_ int32, msgs []*pb.RaftMessage) {
	for _, m := range msgs {
		select {
		case r.sent <- m:
		default:
		}
	}
}

// A replica can be told of its removal together with what happened next. That is none of
// its business any more, least of all a split, which would give it a part in a range that
// has no place for it.
func TestRemovedReplicaDoesNotFollowTheRange(t *testing.T) {
	s := newLoneStore(t)
	r := start(t, s)
	change := func(c *pb.DescriptorChange) []byte {
		data, err := proto.Marshal(&pb.Command{Now: pb.FromHLC(s.Clock.Now()), Change: c})
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	others := []*pb.ReplicaDescriptor{{NodeId: 2, ReplicaId: 2}, {NodeId: 3, ReplicaId: 3}}
	appendEntries(s, 5,
		change(&pb.DescriptorChange{Range: &pb.RangeDescriptor{RangeId: 1, Generation: 2, Replicas: others, NextReplicaId: 4}}),
		change(&pb.DescriptorChange{
			Range:    &pb.RangeDescriptor{RangeId: 1, Generation: 3, EndKey: []byte("m"), Replicas: others, NextReplicaId: 4},
			SplitOff: &pb.RangeDescriptor{RangeId: 2, Generation: 3, StartKey: []byte("m"), Replicas: others, NextReplicaId: 4}}))
	for deadline := time.Now().Add(5 * time.Second); r.Descriptor().Generation == 1; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the commands were not applied")
		}
	}
	if got := r.Descriptor(); got.Generation != 2 || len(s.Replicas()) != 1 {
		t.Errorf("the replica believes that the range is %v, and the store has %d", got, len(s.Replicas()))
	}
	// As before, it can be brought up after a restart, and then be removed.
	s.Stop()
	again := NewStore(s.StoreConfig)
	r = start(t, again)
	if r == nil || r.ID() != 1 {
		t.Fatalf("after a restart the replica is %v", r)
	}
	if err := again.Remove(r); err != nil {
		t.Fatal(err)
	}
}
