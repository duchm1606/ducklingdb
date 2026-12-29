package kvserver

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/raft"
	"github.com/duchm1606/ducklingdb/internal/storage/lsm"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
	"google.golang.org/protobuf/proto"
)

// These tests play the part of a transaction's coordinator, so that they can stop
// at any point, or do what a real one never would.

// newReplicaWithClock returns a started replica that takes the time from wall.
func newReplicaWithClock(t *testing.T, id uint64, peers []uint64, wall hlc.WallClock, send func([]raft.Message)) *Replica {
	t.Helper()
	eng, err := lsm.OpenLSM(lsm.LSMOptions{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { eng.Close() })
	logStorage := raft.NewLSMLogStorage(eng)
	r := NewReplica(id, raft.NewRawNode(id, peers, logStorage), logStorage, eng, hlc.NewClock(wall, 500*time.Millisecond), send)
	t.Cleanup(r.Stop)
	return r
}

// newLeader returns the leader of a group of one, and the clock it runs on.
func newLeader(t *testing.T) (*Replica, *hlc.ManualClock) {
	t.Helper()
	wall := hlc.NewManualClock(time.Now().UnixNano())
	r := newReplicaWithClock(t, 1, []uint64{1}, wall, func([]raft.Message) {})
	r.Start()
	waitLeaderSingle(t, r)
	return r, wall
}

// begin returns a transaction whose last byte of the ID is also its priority.
func begin(r *Replica, id byte) *pb.TxnMeta {
	now := pb.FromHLC(r.clock.Now())
	return &pb.TxnMeta{
		Id: []byte{15: id}, Priority: int32(id), ActiveSince: now,
		ReadTimestamp: now, WriteTimestamp: now, MaxTimestamp: now,
	}
}

func sendTxn(t *testing.T, r *Replica, txn *pb.TxnMeta, reqs ...*pb.RequestUnion) *pb.BatchResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	txn.Sequence++
	resp, err := r.Send(ctx, &pb.BatchRequest{Header: &pb.Header{Txn: txn}, Requests: reqs})
	if err != nil {
		t.Errorf("send: %v", err)
		return &pb.BatchResponse{Error: &pb.Error{Message: err.Error()}}
	}
	if resp.Error == nil {
		txn.WriteTimestamp = resp.WriteTimestamp
	}
	return resp
}

func mustSendTxn(t *testing.T, r *Replica, txn *pb.TxnMeta, reqs ...*pb.RequestUnion) *pb.BatchResponse {
	t.Helper()
	resp := sendTxn(t, r, txn, reqs...)
	if resp.Error != nil {
		t.Fatalf("txn %d: %s", txn.Priority, resp.Error.Message)
	}
	return resp
}

func commit(keys ...string) *pb.RequestUnion {
	req := &pb.EndTxnRequest{Commit: true}
	for _, key := range keys {
		req.Keys = append(req.Keys, []byte(key))
	}
	return &pb.RequestUnion{Value: &pb.RequestUnion_EndTxn{EndTxn: req}}
}

func resolve(txn *pb.TxnMeta, status pb.TxnStatus, at *pb.Timestamp, key string) *pb.RequestUnion {
	return &pb.RequestUnion{Value: &pb.RequestUnion_ResolveIntent{ResolveIntent: &pb.ResolveIntentRequest{
		Key: []byte(key), TxnId: txn.Id, Status: status, Timestamp: at}}}
}

func wantGet(t *testing.T, r *Replica, key, want string) {
	t.Helper()
	resp, err := send(t, r, get(key))
	if err != nil || resp.Error != nil {
		t.Errorf("get %s: %v, %v", key, err, resp.GetError())
	} else if got := string(resp.Responses[0].GetGet().GetValue().GetRawBytes()); got != want {
		t.Errorf("%s = %q, want %q", key, got, want)
	}
}

func TestWritesMoveAboveEarlierReads(t *testing.T) {
	r, wall := newLeader(t)
	start := r.clock.Now()
	wall.Increment(1000)
	scan := &pb.RequestUnion{Value: &pb.RequestUnion_Scan{Scan: &pb.ScanRequest{StartKey: []byte("a"), EndKey: []byte("m")}}}
	resp, err := send(t, r, scan)
	if err != nil {
		t.Fatal(err)
	}
	readAt := pb.ToHLC(resp.WriteTimestamp)

	for key, above := range map[string]bool{"c": true, "x": false} { // c did not exist when it was scanned
		resp, err := r.Send(context.Background(), &pb.BatchRequest{
			Header: &pb.Header{Timestamp: pb.FromHLC(start)}, Requests: []*pb.RequestUnion{put(key, "v")}})
		if err != nil || resp.Error != nil {
			t.Fatalf("put: %v, %v", err, resp.GetError())
		}
		if got := pb.ToHLC(resp.WriteTimestamp); readAt.Less(got) != above {
			t.Errorf("%s was written at %v; the scan of [a, m) was at %v", key, got, readAt)
		}
	}
}

func TestReadingAKeyDoesNotPushOnesOwnWriteToIt(t *testing.T) {
	r, _ := newLeader(t)
	txn := begin(r, 1)
	before := proto.CloneOf(txn.WriteTimestamp)
	mustSendTxn(t, r, txn, get("k"))
	mustSendTxn(t, r, txn, put("k", "v"))
	if !proto.Equal(txn.WriteTimestamp, before) {
		t.Fatalf("the write moved from %v to %v", before, txn.WriteTimestamp)
	}
	mustSendTxn(t, r, txn, commit())
}

func TestWriterWaitsForLockAndIsWokenByCommit(t *testing.T) {
	r, _ := newLeader(t)
	holder, waiter := begin(r, 2), begin(r, 1)
	mustSendTxn(t, r, holder, put("k", "first"))

	done := make(chan struct{})
	go func() {
		defer close(done)
		mustSendTxn(t, r, waiter, put("k", "second"))
	}()
	select {
	case <-done:
		t.Fatal("wrote over the intent of a running transaction with a higher priority")
	case <-time.After(3 * pushDelay):
	}

	mustSendTxn(t, r, holder, commit("k"))
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("still waiting for a lock that was released")
	}
	if !pb.ToHLC(holder.WriteTimestamp).Less(pb.ToHLC(waiter.WriteTimestamp)) {
		t.Errorf("the second write is at %v, not above the first at %v", waiter.WriteTimestamp, holder.WriteTimestamp)
	}
}

func TestDeadlockIsBrokenInFavourOfHigherPriority(t *testing.T) {
	r, _ := newLeader(t)
	low, high := begin(r, 1), begin(r, 2)
	mustSendTxn(t, r, low, put("a", "low"))
	mustSendTxn(t, r, high, put("b", "high"))

	lowDone := make(chan *pb.BatchResponse, 1)
	go func() { lowDone <- sendTxn(t, r, low, put("b", "low")) }()
	mustSendTxn(t, r, high, put("a", "high"))
	mustSendTxn(t, r, high, commit())
	if resp := <-lowDone; resp.Error.GetTxnRetry() == nil {
		t.Errorf("the loser got %v, want to be told to retry", resp)
	}
	if resp := sendTxn(t, r, low, commit()); resp.Error.GetTxnRetry() == nil {
		t.Errorf("the loser's commit returned %v, want a retry error", resp)
	}
	wantGet(t, r, "a", "high")
	wantGet(t, r, "b", "high")
}

// The coordinator commits and disappears before it has told anyone.
func TestIntentsOfCommittedTransactionAreResolvedByReaders(t *testing.T) {
	r, _ := newLeader(t)
	txn := begin(r, 1)
	mustSendTxn(t, r, txn, put("a", "new"), put("b", "new"))
	mustSendTxn(t, r, txn, commit())
	wantGet(t, r, "a", "new")
	wantGet(t, r, "b", "new")
}

func TestAbandonedTransactionIsAbortedOnceItExpires(t *testing.T) {
	r, wall := newLeader(t)
	proposePut(t, r, []byte("k"), []byte("old"))
	txn := begin(r, 100)
	mustSendTxn(t, r, txn, put("k", "abandoned"))
	heartbeat := &pb.RequestUnion{Value: &pb.RequestUnion_HeartbeatTxn{HeartbeatTxn: &pb.HeartbeatTxnRequest{}}}

	overwrite := func(timeout time.Duration) error {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		_, err := r.Send(ctx, &pb.BatchRequest{Requests: []*pb.RequestUnion{put("k", "new")}})
		return err
	}
	// A heartbeat gives it another TxnExpiry from that moment.
	wall.Increment(int64(TxnExpiry) - 1)
	mustSendTxn(t, r, txn, heartbeat)
	wall.Increment(int64(TxnExpiry) - 1)
	if err := overwrite(3 * pushDelay); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("overwriting a live transaction's intent returned %v", err)
	}
	wall.Increment(2)
	if err := overwrite(5 * time.Second); err != nil {
		t.Fatalf("the intent of an expired transaction is still in the way: %v", err)
	}
	if resp := sendTxn(t, r, txn, commit()); resp.Error.GetTxnRetry() == nil {
		t.Errorf("the expired transaction's commit returned %v, want a retry error", resp)
	}
	wantGet(t, r, "k", "new")
}

// No record is written for a transaction found to be expired without one. It must
// be just as impossible to commit afterwards.
func TestExpiredTransactionWithoutRecordCannotCommit(t *testing.T) {
	r, wall := newLeader(t)
	txn := begin(r, 1)
	mustSendTxn(t, r, txn, put("k", "abandoned"))
	wall.Increment(int64(TxnExpiry) + 1)
	wantGet(t, r, "k", "")
	for _, late := range []*pb.RequestUnion{put("k", "late"), get("k"), commit()} {
		if resp := sendTxn(t, r, txn, late); resp.Error.GetTxnRetry() == nil {
			t.Errorf("%v returned %v, want a retry error", late, resp)
		}
	}
	wantGet(t, r, "k", "")
}

func TestReaderIsNotHeldUpByRunningWriter(t *testing.T) {
	for _, isolation := range []pb.Isolation{pb.Isolation_SERIALIZABLE, pb.Isolation_SNAPSHOT} {
		t.Run(isolation.String(), func(t *testing.T) {
			r, _ := newLeader(t)
			proposePut(t, r, []byte("k"), []byte("old"))
			writer := begin(r, 100)
			writer.Isolation = isolation
			mustSendTxn(t, r, writer, put("k", "new"))

			reader := begin(r, 1)
			resp := mustSendTxn(t, r, reader, get("k"))
			if got := string(resp.Responses[0].GetGet().GetValue().GetRawBytes()); got != "old" {
				t.Fatalf("read %q, want the last committed value", got)
			}

			// The writer has to commit above the read now, or the reader would have
			// missed something that happened before.
			readAt := pb.ToHLC(reader.ReadTimestamp)
			resp = sendTxn(t, r, writer, commit())
			switch isolation {
			case pb.Isolation_SNAPSHOT:
				if at := pb.ToHLC(resp.Responses[0].GetEndTxn().GetCommitTimestamp()); !readAt.Less(at) {
					t.Errorf("committed at %v, below the read at %v", at, readAt)
				}
			case pb.Isolation_SERIALIZABLE:
				if at := pb.ToHLC(resp.Error.GetSnapshotTooOld().GetRetryTimestamp()); !readAt.Less(at) {
					t.Errorf("got %v, want to be told of a push above %v", resp, readAt)
				}
			}
			again := mustSendTxn(t, r, reader, get("k"))
			if got := string(again.Responses[0].GetGet().GetValue().GetRawBytes()); got != "old" {
				t.Errorf("the reader's snapshot changed to %q", got)
			}
		})
	}
}

// Every reader waiting for a writer pushes it. The first push has to do for all of
// them, or a popular key would see nothing but pushes.
func TestOnePushServesAllReadersWaiting(t *testing.T) {
	r, _ := newLeader(t)
	writer := begin(r, 100)
	mustSendTxn(t, r, writer, put("k", "v"))
	first, second := begin(r, 1), begin(r, 2)
	mustSendTxn(t, r, first, get("k"))

	applied := r.AppliedIndex()
	start := time.Now()
	mustSendTxn(t, r, second, get("k"))
	if waited := time.Since(start); waited >= pushDelay {
		t.Errorf("the second reader waited for %s, although the writer was already out of its way", waited)
	}
	if now := r.AppliedIndex(); now != applied {
		t.Errorf("the second read took %d replicated commands, want none", now-applied)
	}
}

func TestReaderPassesAllIntentsInItsWayAtOnce(t *testing.T) {
	r, _ := newLeader(t)
	const writers = 10
	for id := byte(1); id <= writers; id++ {
		mustSendTxn(t, r, begin(r, id), put(string([]byte{'a', id}), "v"))
	}
	start := time.Now()
	if resp, err := send(t, r, &pb.RequestUnion{Value: &pb.RequestUnion_Scan{
		Scan: &pb.ScanRequest{StartKey: []byte("a"), EndKey: []byte("b")}}}); err != nil || resp.Error != nil {
		t.Fatalf("scan: %v, %v", err, resp.GetError())
	}
	if took := time.Since(start); took > writers/2*pushDelay {
		t.Errorf("the scan took %s; it seems to have waited for %d transactions one after another", took, writers)
	}
}

// The transaction may have read what has changed, and then it cannot commit. Until
// that is settled it must not lock the key against others, which can.
func TestWriteOverUnseenChangeLeavesNoIntent(t *testing.T) {
	for _, isolation := range []pb.Isolation{pb.Isolation_SERIALIZABLE, pb.Isolation_SNAPSHOT} {
		t.Run(isolation.String(), func(t *testing.T) {
			r, _ := newLeader(t)
			txn := begin(r, 100)
			txn.Isolation = isolation
			proposePut(t, r, []byte("k"), []byte("theirs"))

			if resp := sendTxn(t, r, txn, put("k", "mine")); resp.Error.GetSnapshotTooOld() == nil {
				t.Fatalf("got %v, want to be told to move the snapshot", resp)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*pushDelay)
			defer cancel()
			if resp, err := r.Send(ctx, &pb.BatchRequest{Requests: []*pb.RequestUnion{put("k", "third")}}); err != nil || resp.Error != nil {
				t.Errorf("somebody else's write: %v, %v", err, resp.GetError())
			}

			// With its snapshot where it is told to move it, it can write.
			retry := sendTxn(t, r, txn, put("k", "mine")).Error.GetSnapshotTooOld().GetRetryTimestamp()
			txn.ReadTimestamp, txn.WriteTimestamp = retry, retry
			mustSendTxn(t, r, txn, put("k", "mine"))
			mustSendTxn(t, r, txn, commit("k"))
			wantGet(t, r, "k", "mine")
		})
	}
}

func TestFinishedTransactionIgnoresStragglers(t *testing.T) {
	r, _ := newLeader(t)
	txn := begin(r, 1)
	mustSendTxn(t, r, txn, put("k", "v"))
	refresh := &pb.RequestUnion{Value: &pb.RequestUnion_Refresh{Refresh: &pb.RefreshRequest{
		StartKey: []byte("a"), EndKey: []byte("z"), From: &pb.Timestamp{WallTime: txn.ReadTimestamp.WallTime - 1}}}}
	first := mustSendTxn(t, r, txn, refresh, commit()).Responses[1].GetEndTxn()
	mustSendTxn(t, r, txn, resolve(txn, pb.TxnStatus_COMMITTED, first.CommitTimestamp, "k"))

	// Its own write, now committed, must not make the refresh fail.
	again := mustSendTxn(t, r, txn, refresh, commit()).Responses[1].GetEndTxn()
	if !proto.Equal(first, again) {
		t.Errorf("repeating the commit returned %v, the first time it was %v", again, first)
	}
	if resp := sendTxn(t, r, txn, put("k", "straggler")); resp.Error.GetTxnRetry() == nil {
		t.Errorf("a write after the commit returned %v", resp)
	}
	wantGet(t, r, "k", "v")
}

func TestUncertaintyEndsAtTheLeadersClock(t *testing.T) {
	r, wall := newLeader(t)
	txn := begin(r, 1)
	txn.ActiveSince = nil
	limit := pb.ToHLC(txn.ReadTimestamp)
	limit.WallTime += int64(time.Second)
	txn.MaxTimestamp = pb.FromHLC(limit)

	// Written before the transaction first came here, at a later timestamp than its
	// own: it may have known about it.
	wall.Increment(1000)
	proposePut(t, r, []byte("k"), []byte("v"))
	resp := sendTxn(t, r, txn, get("k"))
	retry := resp.Error.GetSnapshotTooOld().GetRetryTimestamp()
	if retry == nil {
		t.Fatalf("got %v, want an uncertainty error", resp)
	}
	txn.Observed = map[int32]*pb.Timestamp{resp.NodeId: resp.Observed}
	txn.ReadTimestamp, txn.WriteTimestamp = retry, retry
	if resp := mustSendTxn(t, r, txn, get("k")); string(resp.Responses[0].GetGet().GetValue().GetRawBytes()) != "v" {
		t.Errorf("got %v after the retry, want v", resp)
	}

	// Written afterwards: certainly unknown to it, though still within the window.
	wall.Increment(1000)
	proposePut(t, r, []byte("k"), []byte("later"))
	if resp := mustSendTxn(t, r, txn, get("k")); string(resp.Responses[0].GetGet().GetValue().GetRawBytes()) != "v" {
		t.Errorf("got %v, want the value of the snapshot", resp)
	}
}

// slowTransport can hold back log entries while heartbeats keep flowing.
type slowTransport struct {
	*gatedTransport
	holdEntries atomic.Bool
}

func (tr *slowTransport) send(msgs []raft.Message) {
	for _, m := range msgs {
		if !tr.holdEntries.Load() || len(m.Entries) == 0 {
			tr.gatedTransport.send([]raft.Message{m})
		}
	}
}

func newSlowGroup(t *testing.T) *slowTransport {
	t.Helper()
	tr := &slowTransport{gatedTransport: newGatedTransport()}
	for id := uint64(1); id <= 3; id++ {
		tr.replicas[id] = newReplicaWithClock(t, id, []uint64{1, 2, 3}, hlc.SystemWallClock(), tr.send)
	}
	for _, r := range tr.replicas {
		r.Start()
	}
	return tr
}

// When its caller gives up, a write that is already in the log goes on. A read at a
// higher timestamp has to wait for it, or it would miss a value below its own
// timestamp that then appears.
func TestAbandonedWriteStillBlocksReads(t *testing.T) {
	tr := newSlowGroup(t)
	leader := waitForLeader(t, tr.gatedTransport, 5*time.Second)
	proposePut(t, leader, []byte("k"), []byte("old"))

	tr.holdEntries.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := leader.Send(ctx, &pb.BatchRequest{Requests: []*pb.RequestUnion{put("k", "new")}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the write returned %v before it was replicated", err)
	}
	time.AfterFunc(200*time.Millisecond, func() { tr.holdEntries.Store(false) })
	wantGet(t, leader, "k", "new")
}

// Whoever leads next must not write below a read its predecessor has served, even
// if its own clock is behind.
func TestNewLeaderWritesAboveReadsOfItsPredecessor(t *testing.T) {
	tr := newSlowGroup(t)
	old := waitForLeader(t, tr.gatedTransport, 5*time.Second)
	before := old.clock.Now()

	// The read's timestamp comes from a node whose clock is far ahead.
	readAt := hlc.Timestamp{WallTime: time.Now().Add(time.Hour).UnixNano()}
	resp, err := old.Send(context.Background(), &pb.BatchRequest{
		Header: &pb.Header{Timestamp: pb.FromHLC(readAt)}, Requests: []*pb.RequestUnion{get("k")}})
	if err != nil || resp.Error != nil {
		t.Fatalf("read: %v, %v", err, resp.GetError())
	}

	tr.partition(old.id)
	var next *Replica
	for deadline := time.Now().Add(5 * time.Second); next == nil; time.Sleep(10 * time.Millisecond) {
		if next = currentLeader(tr.gatedTransport); time.Now().After(deadline) {
			t.Fatal("no new leader")
		}
	}
	resp, err = next.Send(context.Background(), &pb.BatchRequest{
		Header: &pb.Header{Timestamp: pb.FromHLC(before)}, Requests: []*pb.RequestUnion{put("k", "v")}})
	if err != nil || resp.Error != nil {
		t.Fatalf("write: %v, %v", err, resp.GetError())
	}
	if at := pb.ToHLC(resp.WriteTimestamp); !readAt.Less(at) {
		t.Errorf("the new leader wrote at %v, although the key had been read at %v", at, readAt)
	}
}
