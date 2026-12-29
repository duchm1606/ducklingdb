package kvserver

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/storage"
	"github.com/duchm1606/ducklingdb/internal/storage/mvcc"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
	"google.golang.org/protobuf/proto"
)

// TxnExpiry is how long after its last heartbeat a transaction is presumed dead.
// Until then others wait for it; afterwards any of them may abort it.
const TxnExpiry = 5 * time.Second

// rejection is the failure of a request, as opposed to the failure of the
// machinery executing it. All replicas reach the same verdict.
type rejection struct{ reason *pb.Error }

func (r *rejection) Error() string { return r.reason.Message }

func reject(format string, args ...any) error {
	return &rejection{&pb.Error{Message: fmt.Sprintf(format, args...)}}
}

// rejectTxn says that the transaction has to start over.
func rejectTxn(format string, args ...any) error {
	return &rejection{&pb.Error{
		Message: fmt.Sprintf(format, args...),
		Detail:  &pb.Error_TxnRetry{TxnRetry: &pb.TxnRetryError{}},
	}}
}

// snapshotTooOld says that the transaction has to move its snapshot to retry.
func snapshotTooOld(retry hlc.Timestamp, format string, args ...any) error {
	return &rejection{&pb.Error{
		Message: fmt.Sprintf(format, args...),
		Detail:  &pb.Error_SnapshotTooOld{SnapshotTooOld: &pb.SnapshotTooOldError{RetryTimestamp: pb.FromHLC(retry)}},
	}}
}

// evaluation executes one command.
type evaluation struct {
	eng     storage.Engine
	now     hlc.Timestamp
	txn     *pb.TxnMeta // nil outside of a transaction
	readTS  hlc.Timestamp
	writeTS hlc.Timestamp
	reader  mvcc.ReadOptions
	writer  *mvcc.TxnMeta // nil outside of a transaction
}

// evaluate executes cmd against eng. The outcome depends only on the two of them,
// so every replica that applies cmd at the same place in the log agrees on it.
//
// If the response carries an error, nothing the command wrote to eng may be kept.
// A non-nil error means that eng failed and there is no outcome.
func evaluate(eng storage.Engine, cmd *pb.Command) (*pb.BatchResponse, error) {
	resp, err := newEvaluation(eng, cmd).run(cmd.Batch.GetRequests())
	var rejected *rejection
	if errors.As(err, &rejected) {
		return &pb.BatchResponse{Error: rejected.reason}, nil
	}
	return resp, err
}

func newEvaluation(eng storage.Engine, cmd *pb.Command) *evaluation {
	header := cmd.Batch.GetHeader()
	ts := pb.ToHLC(header.GetTimestamp())
	e := &evaluation{eng: eng, now: pb.ToHLC(cmd.Now), txn: header.GetTxn(), readTS: ts, writeTS: ts}
	if e.txn != nil {
		id := pb.ToTxnID(e.txn.Id)
		e.readTS = pb.ToHLC(e.txn.ReadTimestamp)
		e.writeTS = pb.ToHLC(e.txn.WriteTimestamp)
		e.reader = mvcc.ReadOptions{Txn: &id, MaxTimestamp: pb.ToHLC(e.txn.MaxTimestamp)}
		e.writer = &mvcc.TxnMeta{
			ID: id, Priority: e.txn.Priority, Seq: e.txn.Sequence,
			ActiveSince: pb.ToHLC(e.txn.ActiveSince),
		}
	}
	return e
}

func (e *evaluation) run(reqs []*pb.RequestUnion) (*pb.BatchResponse, error) {
	if done, err := e.checkTxn(reqs); done != nil || err != nil {
		return done, err
	}
	resp := &pb.BatchResponse{}
	for _, req := range reqs {
		r, err := e.execute(req)
		if err != nil {
			return nil, err
		}
		resp.Responses = append(resp.Responses, r)
	}
	return resp, nil
}

// checkTxn rejects work on behalf of a transaction that is over. If it was aborted
// some of its writes may be gone, and it would not see them. If it committed, the
// request is a delayed duplicate, and an intent it left behind would be taken for
// a part of the transaction.
//
// A repeated commit gets the original answer, before anything else in the batch
// has a chance to fail: the refreshes that came with it need not pass again now
// that the transaction's own writes are in place.
func (e *evaluation) checkTxn(reqs []*pb.RequestUnion) (*pb.BatchResponse, error) {
	if e.txn.GetActiveSince() == nil {
		return nil, nil // it has written nothing, so nobody can have aborted it
	}
	depends, commits := false, false
	for _, req := range reqs {
		switch v := req.Value.(type) {
		case *pb.RequestUnion_Get, *pb.RequestUnion_Scan, *pb.RequestUnion_Refresh,
			*pb.RequestUnion_Put, *pb.RequestUnion_Delete:
			depends = true
		case *pb.RequestUnion_EndTxn:
			commits = v.EndTxn.Commit
		}
	}
	if !depends && !commits {
		return nil, nil
	}
	rec, err := e.record(e.writer.ID, e.writer.ActiveSince)
	switch {
	case err != nil:
		return nil, err
	case rec.Status == pb.TxnStatus_PENDING:
		return nil, nil
	case rec.Status == pb.TxnStatus_COMMITTED && commits:
		resp := &pb.BatchResponse{Responses: make([]*pb.ResponseUnion, len(reqs))}
		for i, req := range reqs {
			resp.Responses[i] = &pb.ResponseUnion{}
			if req.GetEndTxn() != nil {
				resp.Responses[i].Value = &pb.ResponseUnion_EndTxn{
					EndTxn: &pb.EndTxnResponse{CommitTimestamp: rec.WriteTimestamp}}
			}
		}
		return resp, nil
	default:
		return nil, rejectTxn("transaction %x is already %s", e.txn.Id[:4], rec.Status)
	}
}

// record returns the transaction's record. If there is none, the transaction is
// running, unless it is so old that it would have had to create one by now: then
// it is over, and its record has been removed or was never written.
//
// So once a transaction has expired, the absence of a record is as final as an
// ABORTED one.
func (e *evaluation) record(id mvcc.TxnID, activeSince hlc.Timestamp) (*pb.TxnRecord, error) {
	data, err := mvcc.MVCCGet(e.eng, keys.TxnRecord(id[:]), hlc.Timestamp{}, mvcc.ReadOptions{})
	if errors.Is(err, storage.ErrKeyNotFound) {
		rec := &pb.TxnRecord{Heartbeat: pb.FromHLC(activeSince)}
		if e.expired(rec) {
			rec.Status = pb.TxnStatus_ABORTED
		}
		return rec, nil
	}
	if err != nil {
		return nil, err
	}
	rec := &pb.TxnRecord{}
	return rec, proto.Unmarshal(data, rec)
}

func (e *evaluation) setRecord(id mvcc.TxnID, rec *pb.TxnRecord) error {
	data, err := proto.Marshal(rec)
	if err != nil {
		return err
	}
	return mvcc.MVCCPut(e.eng, keys.TxnRecord(id[:]), hlc.Timestamp{}, data, nil)
}

func (e *evaluation) expired(rec *pb.TxnRecord) bool {
	return e.now.WallTime-rec.Heartbeat.GetWallTime() > int64(TxnExpiry)
}

func (e *evaluation) execute(req *pb.RequestUnion) (*pb.ResponseUnion, error) {
	switch v := req.Value.(type) {
	case *pb.RequestUnion_Get:
		value, err := mvcc.MVCCGet(e.eng, v.Get.Key, e.readTS, e.reader)
		resp := &pb.GetResponse{}
		if err == nil {
			resp.Value = e.value(value)
		} else if !errors.Is(err, storage.ErrKeyNotFound) {
			return nil, e.readFailed(err)
		}
		return &pb.ResponseUnion{Value: &pb.ResponseUnion_Get{Get: resp}}, nil

	case *pb.RequestUnion_Scan:
		opts := e.reader
		opts.MaxKeys = v.Scan.MaxKeys
		kvs, err := mvcc.MVCCScan(e.eng, v.Scan.StartKey, v.Scan.EndKey, e.readTS, opts)
		if err != nil {
			return nil, e.readFailed(err)
		}
		resp := &pb.ScanResponse{Rows: make([]*pb.KeyValue, len(kvs))}
		for i, kv := range kvs {
			resp.Rows[i] = &pb.KeyValue{Key: kv.Key, Value: e.value(kv.Value)}
		}
		return &pb.ResponseUnion{Value: &pb.ResponseUnion_Scan{Scan: resp}}, nil

	case *pb.RequestUnion_Refresh:
		changed, err := mvcc.MVCCChanged(e.eng, v.Refresh.StartKey, v.Refresh.EndKey,
			pb.ToHLC(v.Refresh.From), e.readTS, e.reader.Txn)
		if err != nil {
			return nil, e.readFailed(err)
		}
		if changed {
			return nil, rejectTxn("something the transaction read in [%q, %q) has changed", v.Refresh.StartKey, v.Refresh.EndKey)
		}
		return &pb.ResponseUnion{Value: &pb.ResponseUnion_Refresh{Refresh: &pb.RefreshResponse{}}}, nil

	case *pb.RequestUnion_Put:
		if err := e.checkSnapshot(v.Put.Key); err != nil {
			return nil, err
		}
		if err := mvcc.MVCCPut(e.eng, v.Put.Key, e.writeTS, v.Put.GetValue().GetRawBytes(), e.writer); err != nil {
			return nil, writeFailed(err)
		}
		return &pb.ResponseUnion{Value: &pb.ResponseUnion_Put{Put: &pb.PutResponse{}}}, nil

	case *pb.RequestUnion_Delete:
		if err := e.checkSnapshot(v.Delete.Key); err != nil {
			return nil, err
		}
		if err := mvcc.MVCCDelete(e.eng, v.Delete.Key, e.writeTS, e.writer); err != nil {
			return nil, writeFailed(err)
		}
		return &pb.ResponseUnion{Value: &pb.ResponseUnion_Delete{Delete: &pb.DeleteResponse{}}}, nil

	case *pb.RequestUnion_ResolveIntent:
		in := v.ResolveIntent
		if err := e.resolveIntent(in.Key, pb.ToTxnID(in.TxnId), in.Status, in.Timestamp); err != nil {
			return nil, err
		}
		return &pb.ResponseUnion{Value: &pb.ResponseUnion_ResolveIntent{ResolveIntent: &pb.ResolveIntentResponse{}}}, nil

	case *pb.RequestUnion_PushTxn:
		resp, err := e.pushTxn(v.PushTxn)
		if err != nil {
			return nil, err
		}
		return &pb.ResponseUnion{Value: &pb.ResponseUnion_PushTxn{PushTxn: resp}}, nil
	}

	if e.txn == nil {
		return nil, reject("unknown request type, or one that needs a transaction: %T", req.Value)
	}
	switch v := req.Value.(type) {
	case *pb.RequestUnion_HeartbeatTxn:
		rec, err := e.record(e.writer.ID, e.writer.ActiveSince)
		if err != nil {
			return nil, err
		}
		if rec.Status == pb.TxnStatus_PENDING {
			rec.Heartbeat = pb.FromHLC(e.now)
			if err := e.setRecord(e.writer.ID, rec); err != nil {
				return nil, err
			}
		}
		return &pb.ResponseUnion{Value: &pb.ResponseUnion_HeartbeatTxn{
			HeartbeatTxn: &pb.HeartbeatTxnResponse{Status: rec.Status}}}, nil

	case *pb.RequestUnion_EndTxn:
		resp, err := e.endTxn(v.EndTxn)
		if err != nil {
			return nil, err
		}
		return &pb.ResponseUnion{Value: &pb.ResponseUnion_EndTxn{EndTxn: resp}}, nil

	case *pb.RequestUnion_RemoveTxn:
		if err := mvcc.MVCCDeleteInline(e.eng, keys.TxnRecord(e.txn.Id)); err != nil {
			return nil, err
		}
		return &pb.ResponseUnion{Value: &pb.ResponseUnion_RemoveTxn{RemoveTxn: &pb.RemoveTxnResponse{}}}, nil

	default:
		return nil, reject("unknown request type: %T", req.Value)
	}
}

func (e *evaluation) value(raw []byte) *pb.Value {
	return &pb.Value{RawBytes: raw, Timestamp: pb.FromHLC(e.readTS)}
}

// checkSnapshot keeps a transaction from overwriting a change it has not seen. It
// has to move its snapshot past the change first, which fails if it has read what
// was changed. A SERIALIZABLE transaction would find that out when it commits, too,
// but until then its intent would hold up others that can still succeed.
func (e *evaluation) checkSnapshot(key []byte) error {
	if len(key) == 0 {
		return reject("a key cannot be empty")
	}
	if e.txn == nil {
		return nil
	}
	last, err := mvcc.MVCCLastCommit(e.eng, key)
	if err != nil {
		return err
	}
	if e.readTS.Less(last) {
		return snapshotTooOld(later(last, e.now), "%q was changed at %s, after the transaction's snapshot at %s", key, last, e.readTS)
	}
	return nil
}

func later(a, b hlc.Timestamp) hlc.Timestamp {
	if a.Less(b) {
		return b
	}
	return a
}

// endTxn commits or aborts the transaction. For a commit, checkTxn has already
// established that it is still running.
func (e *evaluation) endTxn(req *pb.EndTxnRequest) (*pb.EndTxnResponse, error) {
	rec, err := e.record(e.writer.ID, e.writer.ActiveSince)
	if err != nil {
		return nil, err
	}
	if !req.Commit {
		if rec.Status == pb.TxnStatus_COMMITTED {
			return nil, reject("transaction %x has already committed", e.txn.Id[:4])
		}
		rec.Status, rec.WriteTimestamp = pb.TxnStatus_ABORTED, nil
		return &pb.EndTxnResponse{}, e.finishTxn(rec, req.Keys)
	}

	// Somebody may have read past our intents since we last heard.
	commitTS := later(e.writeTS, pb.ToHLC(rec.WriteTimestamp))
	if e.txn.Isolation == pb.Isolation_SERIALIZABLE && e.readTS.Less(commitTS) {
		return nil, snapshotTooOld(commitTS, "the transaction can commit no lower than %s, above its reads at %s", commitTS, e.readTS)
	}
	rec.Status, rec.WriteTimestamp = pb.TxnStatus_COMMITTED, pb.FromHLC(commitTS)
	return &pb.EndTxnResponse{CommitTimestamp: rec.WriteTimestamp}, e.finishTxn(rec, req.Keys)
}

func (e *evaluation) finishTxn(rec *pb.TxnRecord, keys [][]byte) error {
	for _, key := range keys {
		if err := e.resolveIntent(key, e.writer.ID, rec.Status, rec.WriteTimestamp); err != nil {
			return err
		}
	}
	return e.setRecord(e.writer.ID, rec)
}

func (e *evaluation) pushTxn(req *pb.PushTxnRequest) (*pb.PushTxnResponse, error) {
	id := pb.ToTxnID(req.Intent.GetTxnId())
	rec, err := e.record(id, pb.ToHLC(req.Intent.GetTxnActiveSince()))
	if err != nil {
		return nil, err
	}
	answer := func() *pb.PushTxnResponse {
		return &pb.PushTxnResponse{Status: rec.Status, WriteTimestamp: rec.WriteTimestamp}
	}
	above := pb.ToHLC(req.Above)
	switch {
	case rec.Status != pb.TxnStatus_PENDING:
		return answer(), nil
	case e.expired(rec):
		rec.Status = pb.TxnStatus_ABORTED
	case req.Above != nil:
		if above.Less(pb.ToHLC(rec.WriteTimestamp)) {
			return answer(), nil
		}
		// Up to the present, so that one push does for every reader waiting.
		rec.WriteTimestamp = pb.FromHLC(later(above.Next(), e.now))
	case outranks(req):
		rec.Status = pb.TxnStatus_ABORTED
	default:
		return nil, &rejection{&pb.Error{
			Message: fmt.Sprintf("transaction %x is still running", id[:4]),
			Detail:  &pb.Error_PushFailed{PushFailed: &pb.PushFailedError{}},
		}}
	}
	return answer(), e.setRecord(id, rec)
}

// outranks reports whether the writer asking may abort the transaction in its way.
// Of any two transactions exactly one outranks the other, so among those waiting
// for each other in a circle there is always one that can break it.
func outranks(req *pb.PushTxnRequest) bool {
	if req.PusherPriority != req.Intent.GetTxnPriority() {
		return req.PusherPriority > req.Intent.GetTxnPriority()
	}
	return bytes.Compare(req.PusherId, req.Intent.GetTxnId()) > 0
}

// resolveIntent deals with the intent that transaction id may have on key, according
// to the transaction's status. at is where it committed, or was pushed to.
func (e *evaluation) resolveIntent(key []byte, id mvcc.TxnID, status pb.TxnStatus, at *pb.Timestamp) error {
	switch status {
	case pb.TxnStatus_COMMITTED:
		return mvcc.MVCCResolveWriteIntent(e.eng, key, id, mvcc.TxnCommitted, pb.ToHLC(at))
	case pb.TxnStatus_ABORTED:
		return mvcc.MVCCResolveWriteIntent(e.eng, key, id, mvcc.TxnAborted, hlc.Timestamp{})
	default:
		return mvcc.MVCCPushIntent(e.eng, key, id, pb.ToHLC(at))
	}
}

// readFailed describes what a read ran into.
func (e *evaluation) readFailed(err error) error {
	above := later(e.readTS, e.reader.MaxTimestamp)
	var uncertain *mvcc.UncertaintyError
	if errors.As(err, &uncertain) {
		return snapshotTooOld(above, "%s", err)
	}
	return blocked(err, pb.FromHLC(above))
}

// writeFailed describes what a write ran into.
func writeFailed(err error) error {
	var tooOld *mvcc.WriteTooOldError
	if errors.As(err, &tooOld) {
		return &rejection{&pb.Error{
			Message: err.Error(),
			Detail: &pb.Error_WriteTooOld{WriteTooOld: &pb.WriteTooOldError{
				ExistingTimestamp: pb.FromHLC(tooOld.ExistingTimestamp)}},
		}}
	}
	return blocked(err, nil)
}

func blocked(err error, above *pb.Timestamp) error {
	var conflict *mvcc.WriteIntentError
	if !errors.As(err, &conflict) {
		return err
	}
	intents := make([]*pb.Intent, len(conflict.Intents))
	for i, in := range conflict.Intents {
		intents[i] = &pb.Intent{
			Key:            in.Key,
			TxnId:          pb.FromTxnID(in.Txn.ID),
			TxnPriority:    in.Txn.Priority,
			TxnActiveSince: pb.FromHLC(in.Txn.ActiveSince),
			Timestamp:      pb.FromHLC(in.Timestamp),
		}
	}
	return &rejection{&pb.Error{
		Message: err.Error(),
		Detail:  &pb.Error_WriteIntent{WriteIntent: &pb.WriteIntentError{Intents: intents, Above: above}},
	}}
}
