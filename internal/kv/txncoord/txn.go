package txncoord

import (
	"bytes"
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

	// writes are the keys on which it may have intents, and the lowest timestamps that
	// these can have.
	writes map[string]hlc.Timestamp

	hasRecord     atomic.Bool  // the heartbeat may have created a record
	aborted       atomic.Bool  // the heartbeat found out that someone aborted it
	settled       atomic.Int64 // wall time after which nothing unanswered can arrive any more, or 0
	stopHeartbeat func()       // nil until the first attempt to write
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
	var rows []*pb.KeyValue
	for {
		scan := &pb.ScanRequest{StartKey: start, EndKey: end}
		if maxKeys > 0 {
			scan.MaxKeys = maxKeys - int64(len(rows))
		}
		resps, err := t.Send(ctx, &pb.RequestUnion{Value: &pb.RequestUnion_Scan{Scan: scan}})
		if err != nil {
			return nil, err
		}
		got := resps[0].GetScan()
		rows = append(rows, got.Rows...)
		if len(got.ResumeKey) == 0 || maxKeys > 0 && int64(len(rows)) >= maxKeys {
			return rows, nil
		}
		start = got.ResumeKey
	}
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

// Send executes gets, scans, puts and deletes in order. They take a single round trip if
// they are all for the same range. A scan may return less than asked for, and say where to
// go on; see Scan.
func (t *Txn) Send(ctx context.Context, reqs ...*pb.RequestUnion) ([]*pb.ResponseUnion, error) {
	if t.err != nil {
		return nil, t.err
	}
	writes := false
	for _, req := range reqs {
		switch req.Value.(type) {
		case *pb.RequestUnion_Get, *pb.RequestUnion_Scan:
		case *pb.RequestUnion_Put, *pb.RequestUnion_Delete:
			writes = true
			if t.stopHeartbeat == nil {
				t.meta.Anchor = req.Span(nil).Start
				t.meta.ActiveSince = pb.FromHLC(t.db.clock.Now())
				t.startHeartbeat()
			}
		default:
			return nil, fmt.Errorf("txncoord: a transaction cannot send %T", req.Value)
		}
	}
	if writes {
		t.meta.Sequence++
	}
	resps, err := t.send(ctx, reqs)
	if err != nil {
		t.err = err
		return nil, err
	}
	for i, req := range reqs {
		switch req.Value.(type) {
		case *pb.RequestUnion_Get:
			t.addRead(req.Span(nil))
		case *pb.RequestUnion_Scan:
			span := req.Span(nil)
			if resume := resps[i].GetScan().ResumeKey; len(resume) > 0 {
				span.End = resume
			}
			t.addRead(span)
		}
	}
	return resps, nil
}

// addRead remembers what has been read. A scan that takes several steps counts as one.
func (t *Txn) addRead(span keys.Span) {
	if n := len(t.reads); n > 0 && len(span.Start) > 0 && bytes.Equal(t.reads[n-1].End, span.Start) {
		t.reads[n-1].End = span.End
		return
	}
	t.reads = append(t.reads, span)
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
		t.noteLost(lost)
		// Even if the batch has failed, a part of it may have been executed.
		for i, req := range reqs {
			at := len(refreshes) + i
			if lost.IsEmpty() && (at >= len(resp.Responses) || resp.Responses[at].Value == nil) {
				continue
			}
			switch req.Value.(type) {
			case *pb.RequestUnion_Put, *pb.RequestUnion_Delete:
				key := string(req.Span(nil).Start)
				if _, ok := t.writes[key]; !ok {
					t.writes[key] = pb.ToHLC(t.meta.WriteTimestamp)
				}
			}
		}
		if err != nil {
			return nil, err
		}
		for node, ts := range resp.Observed {
			if t.meta.Observed[node] == nil {
				t.meta.Observed[node] = ts
			}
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

// noteLost remembers until when an attempt without an answer may still take effect.
func (t *Txn) noteLost(until hlc.Timestamp) {
	for {
		old := t.settled.Load()
		if until.WallTime <= old || t.settled.CompareAndSwap(old, until.WallTime) {
			return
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
	before := t.settled.Load()
	resps, err := t.send(ctx, []*pb.RequestUnion{t.end(true)})
	if isRetry(err) && t.settled.Load() != before {
		// An attempt that was not answered may have succeeded, and what the next one found
		// changed may be the transaction's own doing. To try to abort it tells.
		resps, err = t.askForOutcome(ctx, err)
	}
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
	t.finishCommit(resps[len(resps)-1].GetEndTxn())
	return nil
}

// askForOutcome returns the answer to the commit if it has succeeded, and otherwise the
// error that it has failed with. From then on it cannot succeed.
func (t *Txn) askForOutcome(ctx context.Context, failure error) ([]*pb.ResponseUnion, error) {
	resp, lost, err := t.db.send(ctx, &pb.BatchRequest{
		Header: &pb.Header{Txn: t.meta}, Requests: []*pb.RequestUnion{t.end(false)}})
	t.noteLost(lost)
	switch {
	case err != nil:
		return nil, err
	case resp.Error != nil:
		return nil, errors.New(resp.Error.Message)
	case resp.Responses[0].GetEndTxn().CommitTimestamp == nil:
		return nil, failure
	default:
		return resp.Responses, nil
	}
}

// finishCommit has the intents resolved that are not on the same range as the record.
//
// Whoever comes across one finds out that it is committed, so there is no need to wait.
// The exception are those that are to be moved to a higher timestamp. Where they are, the
// clock may not have reached that yet, and by it others judge what has happened before
// they began; see kvserver. So the client must not be told of the commit until these are
// in their place, or until the timestamp has passed on all clocks.
func (t *Txn) finishCommit(end *pb.EndTxnResponse) {
	at := pb.ToHLC(end.CommitTimestamp)
	done := keys.Span{Start: end.StartKey, End: end.EndKey}
	var move, stay []*pb.RequestUnion
	for key, ts := range t.writes {
		if done.Contains([]byte(key)) {
			continue
		}
		req := t.resolve(key, pb.TxnStatus_COMMITTED, end.CommitTimestamp)
		if ts.Less(at) {
			move = append(move, req)
		} else {
			stay = append(stay, req)
		}
	}
	moved := make(chan struct{})
	t.db.inBackground(func(ctx context.Context) {
		ok := t.sendAll(ctx, move)
		if ok {
			close(moved)
		}
		if t.sendAll(ctx, stay) && ok {
			t.removeRecord(ctx)
		}
	})
	if len(move) > 0 {
		at.WallTime += int64(t.db.clock.MaxOffset())
		select {
		case <-moved:
		case <-time.After(t.db.until(at)):
		case <-t.db.ctx.Done():
		}
	}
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
	if len(t.writes) == 0 && t.settled.Load() == 0 {
		// Nobody has seen it, which is common for the loser of a conflict. The next
		// attempt need not wait for anything.
		if t.hasRecord.Load() {
			t.db.inBackground(t.removeRecord)
		}
		return
	}
	// The caller's context may be the reason for the rollback, so use another. If this
	// fails, the transaction expires and others remove its intents.
	ctx, cancel := context.WithTimeout(t.db.ctx, cleanupTimeout)
	defer cancel()
	resp, _, err := t.db.send(ctx, &pb.BatchRequest{Header: &pb.Header{Txn: t.meta}, Requests: []*pb.RequestUnion{t.end(false)}})
	if err != nil || resp.Error != nil {
		return
	}
	end := resp.Responses[0].GetEndTxn()
	done := keys.Span{Start: end.StartKey, End: end.EndKey}
	var rest []*pb.RequestUnion
	for key := range t.writes {
		if !done.Contains([]byte(key)) {
			rest = append(rest, t.resolve(key, pb.TxnStatus_ABORTED, nil))
		}
	}
	if t.sendAll(ctx, rest) {
		t.db.inBackground(t.removeRecord)
	}
}

// end returns the request that commits or aborts the transaction, for all of its keys.
func (t *Txn) end(commit bool) *pb.RequestUnion {
	req := &pb.EndTxnRequest{Commit: commit}
	for key := range t.writes {
		req.Keys = append(req.Keys, []byte(key))
	}
	return &pb.RequestUnion{Value: &pb.RequestUnion_EndTxn{EndTxn: req}}
}

func (t *Txn) resolve(key string, status pb.TxnStatus, at *pb.Timestamp) *pb.RequestUnion {
	return &pb.RequestUnion{Value: &pb.RequestUnion_ResolveIntent{ResolveIntent: &pb.ResolveIntentRequest{
		Key: []byte(key), TxnId: t.meta.Id, Status: status, Timestamp: at}}}
}

// sendAll reports whether all of reqs, which may be none, have been executed.
func (t *Txn) sendAll(ctx context.Context, reqs []*pb.RequestUnion) bool {
	if len(reqs) == 0 {
		return true
	}
	resp, lost, err := t.db.send(ctx, &pb.BatchRequest{Header: &pb.Header{}, Requests: reqs})
	t.noteLost(lost)
	return err == nil && resp.Error == nil
}

// removeRecord removes the record of the transaction, which has ended and has no intents
// left. The record is also what keeps a straggling request from having an effect. So it
// has to stay until there can be none.
func (t *Txn) removeRecord(ctx context.Context) {
	if settled := t.settled.Load(); settled != 0 {
		select {
		case <-time.After(t.db.until(hlc.Timestamp{WallTime: settled})):
		case <-ctx.Done():
			return
		}
	}
	t.db.send(ctx, &pb.BatchRequest{Header: &pb.Header{Txn: t.meta}, Requests: []*pb.RequestUnion{
		{Value: &pb.RequestUnion_RemoveTxn{RemoveTxn: &pb.RemoveTxnRequest{}}}}})
}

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
			t.noteLost(lost)
			if err == nil && resp.Error == nil &&
				resp.Responses[0].GetHeartbeatTxn().Status == pb.TxnStatus_ABORTED {
				t.aborted.Store(true)
				return
			}
		}
	}()
}
