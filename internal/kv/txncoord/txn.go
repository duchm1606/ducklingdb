package txncoord

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/kv/kvserver"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
	"google.golang.org/protobuf/proto"
)

var (
	// ErrTxnDone is returned by a transaction that was committed or rolled back.
	ErrTxnDone = errors.New("txncoord: transaction has already ended")
	// ErrAmbiguousCommit means that no answer to the commit arrived in time. The
	// transaction has been committed, or will never be.
	ErrAmbiguousCommit = errors.New("txncoord: it is unknown whether the transaction committed")
)

// RetryError means that the transaction cannot commit because of a conflict. Doing
// the same again in a new transaction may succeed. DB.Run does so by itself.
type RetryError struct{ Reason string }

func (e *RetryError) Error() string { return "restart transaction: " + e.Reason }

func isRetry(err error) bool {
	var retry *RetryError
	return errors.As(err, &retry)
}

// Txn is a transaction in progress. It must not be used concurrently.
//
// After an operation has failed, all that can be done with the transaction is to
// roll it back.
type Txn struct {
	db   *DB
	meta *pb.TxnMeta
	err  error // why no further operations are possible

	// reads are the keys it has read, and validAt a timestamp at which they are known
	// to have the values it saw. It moves its read timestamp ahead of validAt when it
	// has to; the next batch then includes the check that this made no difference.
	reads   []keys.Span
	validAt hlc.Timestamp

	// writes are the keys on which it may have intents.
	writes map[string]struct{}

	hasRecord     atomic.Bool // the heartbeat may have created a record
	aborted       atomic.Bool // the heartbeat found out that someone aborted it
	lostMessages  atomic.Bool // a request without an answer may still arrive somewhere
	stopHeartbeat func()      // nil until the first attempt to write
}

// Get returns the value of key, or nil if it has none.
func (t *Txn) Get(ctx context.Context, key []byte) ([]byte, error) {
	resps, err := t.Send(ctx, &pb.RequestUnion{Value: &pb.RequestUnion_Get{Get: &pb.GetRequest{Key: key}}})
	if err != nil {
		return nil, err
	}
	value := resps[0].GetGet().Value
	if value != nil && value.RawBytes == nil {
		return []byte{}, nil // on the wire, empty looks like absent
	}
	return value.GetRawBytes(), nil
}

// Scan returns up to maxKeys pairs from [start, end), in order. An empty end means
// the end of the keyspace; zero maxKeys means all of them.
func (t *Txn) Scan(ctx context.Context, start, end []byte, maxKeys int64) ([]*pb.KeyValue, error) {
	resps, err := t.Send(ctx, &pb.RequestUnion{Value: &pb.RequestUnion_Scan{
		Scan: &pb.ScanRequest{StartKey: start, EndKey: end, MaxKeys: maxKeys}}})
	if err != nil {
		return nil, err
	}
	return resps[0].GetScan().Rows, nil
}

func (t *Txn) Put(ctx context.Context, key, value []byte) error {
	_, err := t.Send(ctx, &pb.RequestUnion{Value: &pb.RequestUnion_Put{
		Put: &pb.PutRequest{Key: key, Value: &pb.Value{RawBytes: value}}}})
	return err
}

func (t *Txn) Delete(ctx context.Context, key []byte) error {
	_, err := t.Send(ctx, &pb.RequestUnion{Value: &pb.RequestUnion_Delete{Delete: &pb.DeleteRequest{Key: key}}})
	return err
}

// Send executes gets, scans, puts and deletes in order and in a single round trip.
func (t *Txn) Send(ctx context.Context, reqs ...*pb.RequestUnion) ([]*pb.ResponseUnion, error) {
	if t.err != nil {
		return nil, t.err
	}
	var reads []keys.Span
	var writes [][]byte
	for _, req := range reqs {
		switch v := req.Value.(type) {
		case *pb.RequestUnion_Get:
			reads = append(reads, keys.Point(v.Get.Key))
		case *pb.RequestUnion_Scan:
			reads = append(reads, keys.Span{Start: v.Scan.StartKey, End: v.Scan.EndKey})
		case *pb.RequestUnion_Put:
			writes = append(writes, v.Put.Key)
		case *pb.RequestUnion_Delete:
			writes = append(writes, v.Delete.Key)
		default:
			return nil, fmt.Errorf("txncoord: a transaction cannot send %T", v)
		}
	}
	if len(writes) > 0 {
		t.meta.Sequence++
		if t.stopHeartbeat == nil {
			t.meta.ActiveSince = pb.FromHLC(t.db.clock.Now())
			t.startHeartbeat()
		}
	}
	resps, err := t.send(ctx, reqs)
	if err == nil || t.lostMessages.Load() { // otherwise it was certainly not executed
		for _, key := range writes {
			t.writes[string(key)] = struct{}{}
		}
	}
	if err != nil {
		t.err = err
		return nil, err
	}
	t.reads = append(t.reads, reads...)
	return resps, nil
}

// send executes reqs, moving the transaction's timestamps as required.
func (t *Txn) send(ctx context.Context, reqs []*pb.RequestUnion) ([]*pb.ResponseUnion, error) {
	for {
		if t.aborted.Load() {
			return nil, &RetryError{"aborted by another transaction"}
		}
		refreshes := t.refreshes()
		resp, lost, err := t.db.send(ctx, &pb.BatchRequest{
			Header:   &pb.Header{Txn: t.meta},
			Requests: append(refreshes, reqs...),
		})
		if lost {
			t.lostMessages.Store(true)
		}
		if err != nil {
			return nil, err
		}
		if resp.Observed != nil {
			t.meta.Observed[resp.NodeId] = resp.Observed
		}
		switch e := resp.Error; {
		case e == nil:
			t.validAt = pb.ToHLC(t.meta.ReadTimestamp)
			forward(&t.meta.WriteTimestamp, resp.WriteTimestamp)
			return resp.Responses[len(refreshes):], nil
		case e.GetSnapshotTooOld() != nil:
			t.readAt(e.GetSnapshotTooOld().RetryTimestamp)
		case e.GetTxnRetry() != nil:
			return nil, &RetryError{e.Message}
		default:
			return nil, errors.New(e.Message)
		}
	}
}

// readAt moves the transaction's snapshot forward to ts.
func (t *Txn) readAt(ts *pb.Timestamp) {
	forward(&t.meta.ReadTimestamp, ts)
	forward(&t.meta.WriteTimestamp, ts)
}

func forward(ts **pb.Timestamp, to *pb.Timestamp) {
	if pb.ToHLC(*ts).Less(pb.ToHLC(to)) {
		*ts = to
	}
}

// refreshes returns the checks that are due because the snapshot has moved.
func (t *Txn) refreshes() []*pb.RequestUnion {
	if !t.validAt.Less(pb.ToHLC(t.meta.ReadTimestamp)) {
		return nil
	}
	out := make([]*pb.RequestUnion, len(t.reads))
	for i, span := range t.reads {
		out[i] = &pb.RequestUnion{Value: &pb.RequestUnion_Refresh{Refresh: &pb.RefreshRequest{
			StartKey: span.Start, EndKey: span.End, From: pb.FromHLC(t.validAt)}}}
	}
	return out
}

// Commit makes the transaction's writes take effect, all at once.
func (t *Txn) Commit(ctx context.Context) error {
	if t.err != nil {
		return t.err
	}
	if len(t.writes) == 0 {
		t.err = ErrTxnDone
		return nil // everything it read was current at its read timestamp
	}
	if t.meta.Isolation == pb.Isolation_SERIALIZABLE {
		// Its reads and writes have to happen at the same instant.
		t.readAt(t.meta.WriteTimestamp)
	}
	_, err := t.send(ctx, []*pb.RequestUnion{t.end(true)})
	if isRetry(err) {
		t.err = err
		return err
	}
	// Whatever happened, this must not be rolled back any more.
	t.err = ErrTxnDone
	t.stopHeartbeat()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrAmbiguousCommit, err)
	}
	if t.recordIsObsolete() {
		t.removeRecord()
	}
	return nil
}

// Rollback undoes the transaction. It does nothing if the transaction has ended, so
// it can be deferred.
func (t *Txn) Rollback() {
	if errors.Is(t.err, ErrTxnDone) {
		return
	}
	t.err = ErrTxnDone
	if t.stopHeartbeat == nil {
		return // it has never tried to write
	}
	t.stopHeartbeat()
	if len(t.writes) == 0 && !t.lostMessages.Load() {
		// Nobody has seen it, which is common for the loser of a conflict. The next
		// attempt need not wait for anything.
		if t.hasRecord.Load() {
			t.removeRecord()
		}
		return
	}
	// The caller's context may be the reason for the rollback, so use another. If this
	// fails, the transaction expires and others remove its intents.
	ctx, cancel := context.WithTimeout(t.db.ctx, cleanupTimeout)
	defer cancel()
	reqs := []*pb.RequestUnion{t.end(false)}
	if t.recordIsObsolete() {
		reqs = append(reqs, removeRecord)
	}
	t.db.send(ctx, &pb.BatchRequest{Header: &pb.Header{Txn: t.meta}, Requests: reqs})
}

// end returns the request that commits or aborts the transaction, for all of its keys.
func (t *Txn) end(commit bool) *pb.RequestUnion {
	req := &pb.EndTxnRequest{Commit: commit}
	for key := range t.writes {
		req.Keys = append(req.Keys, []byte(key))
	}
	return &pb.RequestUnion{Value: &pb.RequestUnion_EndTxn{EndTxn: req}}
}

var removeRecord = &pb.RequestUnion{Value: &pb.RequestUnion_RemoveTxn{RemoveTxn: &pb.RemoveTxnRequest{}}}

func (t *Txn) removeRecord() {
	t.db.inBackground(func(ctx context.Context) {
		t.db.send(ctx, &pb.BatchRequest{Header: &pb.Header{Txn: t.meta}, Requests: []*pb.RequestUnion{removeRecord}})
	})
}

// recordIsObsolete reports whether the record of the finished transaction can go. It
// is what keeps a straggling write or commit from having an effect, so it has to
// stay if there may be one.
func (t *Txn) recordIsObsolete() bool { return !t.lostMessages.Load() }

// startHeartbeat keeps others from taking the transaction for dead.
func (t *Txn) startHeartbeat() {
	ctx, cancel := context.WithCancel(t.db.ctx)
	stopped := make(chan struct{})
	t.stopHeartbeat = func() {
		cancel()
		<-stopped
	}
	header := &pb.Header{Txn: proto.CloneOf(t.meta)}
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(kvserver.TxnExpiry / 5)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			t.hasRecord.Store(true)
			resp, lost, err := t.db.send(ctx, &pb.BatchRequest{Header: header, Requests: []*pb.RequestUnion{
				{Value: &pb.RequestUnion_HeartbeatTxn{HeartbeatTxn: &pb.HeartbeatTxnRequest{}}}}})
			if lost {
				t.lostMessages.Store(true)
			}
			if err == nil && resp.Error == nil &&
				resp.Responses[0].GetHeartbeatTxn().Status == pb.TxnStatus_ABORTED {
				t.aborted.Store(true)
				return
			}
		}
	}()
}
