package kvserver

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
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

// maxScanBytes is about how much one scan returns. Who wants more has to ask again.
const maxScanBytes = 4 << 20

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
	span    keys.Span // of the range
	now     hlc.Timestamp
	txn     *pb.TxnMeta // nil outside of a transaction
	readTS  hlc.Timestamp
	writeTS hlc.Timestamp
	reader  mvcc.ReadOptions
	writer  *mvcc.TxnMeta // nil outside of a transaction
}

// evaluate executes the batch in cmd against eng, for the range that desc describes. The
// outcome depends only on the three of them, so every replica that applies cmd at the
// same place in the log agrees on it.
//
// If the response carries an error, nothing the command wrote to eng may be kept.
// A non-nil error means that eng failed and there is no outcome.
func evaluate(eng storage.Engine, desc *pb.RangeDescriptor, cmd *pb.Command) (*pb.BatchResponse, error) {
	resp, err := newEvaluation(eng, desc.Span(), cmd).run(cmd.Batch.GetRequests())
	var rejected *rejection
	if errors.As(err, &rejected) {
		return &pb.BatchResponse{Error: rejected.reason}, nil
	}
	return resp, err
}

func newEvaluation(eng storage.Engine, span keys.Span, cmd *pb.Command) *evaluation {
	header := cmd.Batch.GetHeader()
	ts := pb.ToHLC(header.GetTimestamp())
	e := &evaluation{eng: eng, span: span, now: pb.ToHLC(cmd.Now), txn: header.GetTxn(), readTS: ts, writeTS: ts}
	if e.txn != nil {
		id := pb.ToTxnID(e.txn.Id)
		e.readTS = pb.ToHLC(e.txn.ReadTimestamp)
		e.writeTS = pb.ToHLC(e.txn.WriteTimestamp)
		e.reader = mvcc.ReadOptions{Txn: &id, MaxTimestamp: pb.ToHLC(e.txn.MaxTimestamp)}
		e.writer = &mvcc.TxnMeta{
			ID: id, Priority: e.txn.Priority, Seq: e.txn.Sequence,
			ActiveSince: pb.ToHLC(e.txn.ActiveSince), Anchor: e.txn.Anchor,
		}
	}
	return e
}

func (e *evaluation) run(reqs []*pb.RequestUnion) (*pb.BatchResponse, error) {
	for _, req := range reqs {
		if err := e.checkBounds(req); err != nil {
			return nil, err
		}
	}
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

// checkBounds rejects a request that is, at least in part, for another range. A scan is
// not, as it can go on there.
func (e *evaluation) checkBounds(req *pb.RequestUnion) error {
	span := req.Span(e.txn)
	if len(span.Start) == 0 && req.GetScan() == nil && req.GetRefresh() == nil {
		return reject("a key cannot be empty")
	}
	if req.GetScan() != nil && e.span.Contains(span.Start) || e.span.Covers(span) {
		return nil
	}
	return &rejection{&pb.Error{
		Message: fmt.Sprintf("the range does not hold [%q, %q)", span.Start, span.End),
		Detail:  &pb.Error_KeyNotInRange{KeyNotInRange: &pb.KeyNotInRangeError{}},
	}}
}

// checkTxn rejects work on behalf of a transaction that is over. If it was aborted
// some of its writes may be gone, and it would not see them. Whoever took one away has
// left a record in its place, unless it was the transaction itself.
//
// A repeated commit gets the original answer, before anything else in the batch
// has a chance to fail: the refreshes that came with it need not pass again now
// that the transaction's own writes are in place.
func (e *evaluation) checkTxn(reqs []*pb.RequestUnion) (*pb.BatchResponse, error) {
	if e.txn.GetActiveSince() == nil {
		return nil, nil // it has written nothing, so nobody can have aborted it
	}
	commits := slices.ContainsFunc(reqs, func(req *pb.RequestUnion) bool { return req.GetEndTxn().GetCommit() })
	depends := false
	for _, req := range reqs {
		var lost bool
		var err error
		switch v := req.Value.(type) {
		case *pb.RequestUnion_Get:
			depends = true
			lost, err = e.finishedRecord(keys.TxnRecord(v.Get.Key, e.txn.Id))
		case *pb.RequestUnion_Scan, *pb.RequestUnion_Refresh:
			depends = true
			lost, err = e.finishedRecordIn(req.Span(nil).Clip(e.span))
		case *pb.RequestUnion_Put, *pb.RequestUnion_Delete:
			depends = true
		}
		if err != nil {
			return nil, err
		}
		if lost && !commits {
			return nil, e.isOver(pb.TxnStatus_ABORTED)
		}
	}
	if !commits && !(depends && e.span.Contains(e.txn.Anchor)) {
		return nil, nil
	}
	rec, err := e.record(e.txn.Anchor, e.writer.ID, e.writer.ActiveSince)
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
				resp.Responses[i].Value = &pb.ResponseUnion_EndTxn{EndTxn: e.ended(rec)}
			}
		}
		return resp, nil
	default:
		return nil, e.isOver(rec.Status)
	}
}

func (e *evaluation) isOver(status pb.TxnStatus) error {
	return rejectTxn("transaction %x is already %s", e.txn.Id[:4], status)
}

// finishedRecord reports whether there is a record under this engine key that says that
// its transaction is over.
func (e *evaluation) finishedRecord(key []byte) (bool, error) {
	rec, err := e.loadRecord(key)
	return rec.GetStatus() != pb.TxnStatus_PENDING, err
}

// finishedRecordIn does the same for the records that the batch's transaction may have for
// any key of span.
func (e *evaluation) finishedRecordIn(span keys.Span) (bool, error) {
	it, err := e.eng.NewIterator()
	if err != nil {
		return false, err
	}
	defer it.Close()
	records := span.Engine()[0]
	for ok := it.Seek(records.Start); ok && records.Contains(it.Key()); ok = it.Next() {
		if !bytes.HasSuffix(it.Key(), e.txn.Id) {
			continue
		}
		if finished, err := e.finishedRecord(it.Key()); finished || err != nil {
			return finished, err
		}
	}
	return false, nil
}

// record returns the record that decides about a transaction. If there is none, the
// transaction is running, unless it is so old that it would have had to create one by
// now: then it is over, and its record has been removed or was never written.
//
// So once a transaction has expired, the absence of a record is as final as an
// ABORTED one.
func (e *evaluation) record(anchor []byte, id mvcc.TxnID, activeSince hlc.Timestamp) (*pb.TxnRecord, error) {
	rec, err := e.loadRecord(keys.TxnRecord(anchor, id[:]))
	if rec != nil || err != nil {
		return rec, err
	}
	rec = &pb.TxnRecord{Heartbeat: pb.FromHLC(activeSince)}
	if e.expired(rec) {
		rec.Status = pb.TxnStatus_ABORTED
	}
	return rec, nil
}

// loadRecord returns the record under an engine key, or nil if there is none.
func (e *evaluation) loadRecord(key []byte) (*pb.TxnRecord, error) {
	data, err := e.eng.Get(key)
	if errors.Is(err, storage.ErrKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	rec := &pb.TxnRecord{}
	return rec, proto.Unmarshal(data, rec)
}

func (e *evaluation) setRecord(anchor []byte, id mvcc.TxnID, rec *pb.TxnRecord) error {
	data, err := proto.Marshal(rec)
	if err != nil {
		return err
	}
	return e.eng.Put(keys.TxnRecord(anchor, id[:]), data)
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
		opts.MaxKeys, opts.MaxBytes = v.Scan.MaxKeys, maxScanBytes
		want := req.Span(nil)
		span := want.Clip(e.span)
		kvs, resume, err := mvcc.MVCCScan(e.eng, span.Start, span.End, e.readTS, opts)
		if err != nil {
			return nil, e.readFailed(err)
		}
		if resume == nil && !bytes.Equal(span.End, want.End) {
			resume = span.End
		}
		resp := &pb.ScanResponse{Rows: make([]*pb.KeyValue, len(kvs)), ResumeKey: resume}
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
		if err := e.resolveIntent(v.ResolveIntent); err != nil {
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
		rec, err := e.record(e.txn.Anchor, e.writer.ID, e.writer.ActiveSince)
		if err != nil {
			return nil, err
		}
		if rec.Status == pb.TxnStatus_PENDING {
			rec.Heartbeat = pb.FromHLC(e.now)
			if err := e.setRecord(e.txn.Anchor, e.writer.ID, rec); err != nil {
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
		if err := e.eng.Delete(keys.TxnRecord(e.txn.Anchor, e.txn.Id)); err != nil {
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
//
// This also stops a write that was repeated, and arrives when the transaction has already
// committed: then the last change is its own, and not below its snapshot.
func (e *evaluation) checkSnapshot(key []byte) error {
	if e.txn == nil {
		return nil
	}
	last, err := mvcc.MVCCLastCommit(e.eng, key)
	if err != nil {
		return err
	}
	if !last.IsEmpty() && e.readTS.LessEq(last) {
		return snapshotTooOld(later(last.Next(), e.now), "%q was changed at %s, after the transaction's snapshot at %s", key, last, e.readTS)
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
// established that it is still running. An attempt to abort one that has committed
// changes nothing, and gets the answer to the commit.
func (e *evaluation) endTxn(req *pb.EndTxnRequest) (*pb.EndTxnResponse, error) {
	rec, err := e.record(e.txn.Anchor, e.writer.ID, e.writer.ActiveSince)
	if err != nil {
		return nil, err
	}
	switch {
	case req.Commit:
		// Somebody may have read past our intents since we last heard.
		commitTS := later(e.writeTS, pb.ToHLC(rec.WriteTimestamp))
		if e.txn.Isolation == pb.Isolation_SERIALIZABLE && e.readTS.Less(commitTS) {
			return nil, snapshotTooOld(commitTS, "the transaction can commit no lower than %s, above its reads at %s", commitTS, e.readTS)
		}
		rec.Status, rec.WriteTimestamp = pb.TxnStatus_COMMITTED, pb.FromHLC(commitTS)
	case rec.Status != pb.TxnStatus_COMMITTED:
		rec.Status, rec.WriteTimestamp = pb.TxnStatus_ABORTED, nil
	}
	for _, key := range req.Keys {
		if !e.span.Contains(key) {
			continue
		}
		if err := e.resolveIntent(&pb.ResolveIntentRequest{
			Key: key, TxnId: e.txn.Id, Status: rec.Status, Timestamp: rec.WriteTimestamp}); err != nil {
			return nil, err
		}
	}
	return e.ended(rec), e.setRecord(e.txn.Anchor, e.writer.ID, rec)
}

func (e *evaluation) ended(rec *pb.TxnRecord) *pb.EndTxnResponse {
	return &pb.EndTxnResponse{CommitTimestamp: rec.WriteTimestamp, StartKey: e.span.Start, EndKey: e.span.End}
}

func (e *evaluation) pushTxn(req *pb.PushTxnRequest) (*pb.PushTxnResponse, error) {
	id := pb.ToTxnID(req.Intent.GetTxnId())
	rec, err := e.record(req.Intent.GetTxnAnchor(), id, pb.ToHLC(req.Intent.GetTxnActiveSince()))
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
	return answer(), e.setRecord(req.Intent.GetTxnAnchor(), id, rec)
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

// resolveIntent carries out what has been decided about a transaction on one key.
func (e *evaluation) resolveIntent(req *pb.ResolveIntentRequest) error {
	id, at := pb.ToTxnID(req.TxnId), pb.ToHLC(req.Timestamp)
	switch req.Status {
	case pb.TxnStatus_COMMITTED:
		_, err := mvcc.MVCCResolveWriteIntent(e.eng, req.Key, id, mvcc.TxnCommitted, at)
		return err
	case pb.TxnStatus_PENDING:
		return mvcc.MVCCPushIntent(e.eng, req.Key, id, at)
	}
	found, err := mvcc.MVCCResolveWriteIntent(e.eng, req.Key, id, mvcc.TxnAborted, hlc.Timestamp{})
	if err != nil {
		return err
	}
	if req.LeaveRecord {
		if !found {
			return nil
		}
		return e.setRecord(req.Key, id, &pb.TxnRecord{Status: pb.TxnStatus_ABORTED})
	}
	// The transaction itself knows, and no longer needs what others have left for it.
	record := keys.TxnRecord(req.Key, id[:])
	if rec, err := e.loadRecord(record); rec == nil || err != nil {
		return err
	}
	return e.eng.Delete(record)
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
			TxnAnchor:      in.Txn.Anchor,
			Timestamp:      pb.FromHLC(in.Timestamp),
		}
	}
	return &rejection{&pb.Error{
		Message: err.Error(),
		Detail:  &pb.Error_WriteIntent{WriteIntent: &pb.WriteIntentError{Intents: intents, Above: above}},
	}}
}
