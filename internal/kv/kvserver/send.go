package kvserver

import (
	"context"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/kv/kvserver/concurrency"
	"github.com/duchm1606/ducklingdb/internal/kv/tscache"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/storage/lsm"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
	"google.golang.org/protobuf/proto"
)

// pushDelay is how long a request waits for another transaction to finish before
// it takes steps to get past it. Most transactions finish sooner, and waiting is
// cheaper for both sides. It bounds how long a deadlock lasts, and how long a
// reader is held up by a writer.
const pushDelay = 100 * time.Millisecond

// maxReadSteps bounds the memory of the timestamp cache. A point read takes two.
const maxReadSteps = 1 << 14

// leadership is what a leader keeps in memory to isolate transactions from each
// other. It lasts for one term. The next leader, even if that is the same replica,
// starts afresh: it treats everything as having been read up to the moment it took
// over, so it needs to know nothing about what its predecessors served.
type leadership struct {
	ctx     context.Context // canceled when the term ends, with ErrNotLeader as cause
	end     context.CancelCauseFunc
	term    uint64
	ready   chan struct{} // closed when all that earlier leaders committed is applied
	latches concurrency.Latches
	locks   concurrency.LockTable
	reads   *tscache.Cache
}

func newLeadership(ctx context.Context, term uint64, since hlc.Timestamp) *leadership {
	l := &leadership{term: term, ready: make(chan struct{}), reads: tscache.New(since, maxReadSteps)}
	l.ctx, l.end = context.WithCancelCause(ctx)
	return l
}

// becomeReady is called, on the Ready loop, whenever an entry of this term has been
// applied. The first one comes after everything that was committed earlier.
func (l *leadership) becomeReady() {
	select {
	case <-l.ready:
	default:
		close(l.ready)
	}
}

// Send executes a batch and returns its response. It is the only way to read or
// change the replicated state.
//
// A failure that concerns the batch itself is reported in the response. An error
// means the batch was not served: ErrNotLeader guarantees that it had no effect;
// after any other error, writes may still take effect later.
//
// Send deals with everything a leader can settle by itself. It moves writes above
// reads and committed values they conflict with, and gets other transactions out
// of the way, by waiting for them or by pushing them.
func (r *Replica) Send(ctx context.Context, req *pb.BatchRequest) (*pb.BatchResponse, error) {
	l := r.leading.Load()
	if l == nil {
		return nil, ErrNotLeader
	}
	select {
	case <-l.ready:
	case <-l.ctx.Done():
		return nil, context.Cause(l.ctx)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	b := newBatch(req)
	r.clock.Update(b.readTimestamp())
	r.clock.Update(b.writeTimestamp())
	b.fixReadTimestamp(r.id, r.clock)

	for {
		out := r.attempt(ctx, l, b)
		if out.err != nil {
			return nil, out.err
		}
		switch e := out.resp.Error; {
		case e.GetWriteTooOld() != nil:
			b.raiseWriteTimestamp(pb.ToHLC(e.GetWriteTooOld().ExistingTimestamp).Next())
		case e.GetWriteIntent() != nil:
			if err := r.giveWay(ctx, l, b, e.GetWriteIntent(), out.released); err != nil {
				return nil, err
			}
		default:
			out.resp.WriteTimestamp = pb.FromHLC(b.writeTimestamp())
			out.resp.NodeId = int32(r.id)
			out.resp.Observed = b.observed(r.id)
			out.resp.Now = pb.FromHLC(r.clock.Now())
			return out.resp, nil
		}
	}
}

// outcome is what became of one attempt at executing a batch.
type outcome struct {
	resp *pb.BatchResponse
	err  error
	// released is closed when the first intent named in resp is gone.
	released <-chan struct{}
}

// attempt executes b once, isolated from conflicting requests by latches.
//
// The latches are held until the outcome is known, even if the caller stops
// waiting for it. Otherwise a read could slip in ahead of a write that has a lower
// timestamp and is about to be applied, and miss it.
func (r *Replica) attempt(ctx context.Context, l *leadership, b *batch) outcome {
	waitCtx, cancel := mergeCancel(ctx, l.ctx)
	defer cancel()
	guard, err := l.latches.Acquire(waitCtx, b.accesses())
	if err != nil {
		return outcome{err: err}
	}
	settle := func(resp *pb.BatchResponse, err error) outcome {
		defer guard.Release()
		out := outcome{resp: resp, err: err}
		if err != nil {
			return out
		}
		if conflict := resp.Error.GetWriteIntent(); conflict != nil {
			out.released = l.locks.Wait(conflict.Intents[0].Key)
		}
		if resp.Error == nil {
			b.finish(l)
		}
		return out
	}

	// Try the command out. Only if it changes anything does it have to be replicated,
	// and then the outcome that counts is the one reached when it is applied.
	b.raiseAboveReads(l.reads)
	cmd := b.command(r.clock)
	changes := lsm.NewWriteBuffer(r.engine)
	resp, err := evaluate(changes, cmd)
	if err != nil || resp.Error != nil {
		return settle(resp, err)
	}
	if !changes.Empty() {
		return r.propose(ctx, l, cmd, settle)
	}
	// The latches have kept what it read from changing under this leader. What
	// remains to be ruled out is that there has been another in the meantime.
	if err := r.ReadBarrier(ctx); err != nil {
		return settle(nil, err)
	}
	if l.ctx.Err() != nil {
		return settle(nil, context.Cause(l.ctx))
	}
	return settle(resp, nil)
}

// giveWay returns when it is worth trying again after b ran into the intents of
// other transactions: when the first of them is gone, or b has pushed their owners.
func (r *Replica) giveWay(ctx context.Context, l *leadership, b *batch,
	conflict *pb.WriteIntentError, released <-chan struct{}) error {
	timer := time.NewTimer(pushDelay)
	defer timer.Stop()
	select {
	case <-released:
		return nil
	case <-l.ctx.Done():
		return context.Cause(l.ctx)
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
	}

	push, resolve := &pb.BatchRequest{}, &pb.BatchRequest{}
	for _, in := range conflict.Intents {
		push.Requests = append(push.Requests, &pb.RequestUnion{Value: &pb.RequestUnion_PushTxn{
			PushTxn: &pb.PushTxnRequest{Intent: in, Above: conflict.Above,
				PusherId: b.txn().GetId(), PusherPriority: b.txn().GetPriority()}}})
	}
	resp, err := r.Send(ctx, push)
	if err != nil {
		return err
	}
	if resp.Error != nil {
		return nil // it keeps running; go back to waiting
	}
	for i, in := range conflict.Intents {
		pushed := resp.Responses[i].GetPushTxn()
		resolve.Requests = append(resolve.Requests, &pb.RequestUnion{Value: &pb.RequestUnion_ResolveIntent{
			ResolveIntent: &pb.ResolveIntentRequest{
				Key: in.Key, TxnId: in.TxnId, Status: pushed.Status, Timestamp: pushed.WriteTimestamp}}})
	}
	_, err = r.Send(ctx, resolve)
	return err
}

// mergeCancel returns a copy of ctx that is also canceled when other is.
func mergeCancel(ctx, other context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(other, func() { cancel(context.Cause(other)) })
	return ctx, func() { stop(); cancel(nil) }
}

// batch is a request on its way through Send, which adjusts its timestamps.
type batch struct{ req *pb.BatchRequest }

func newBatch(req *pb.BatchRequest) *batch {
	b := &batch{proto.CloneOf(req)}
	if b.req.Header == nil {
		b.req.Header = &pb.Header{}
	}
	return b
}

func (b *batch) txn() *pb.TxnMeta { return b.req.Header.Txn }

func (b *batch) command(clock *hlc.Clock) *pb.Command {
	return &pb.Command{Now: pb.FromHLC(clock.Now()), Batch: b.req}
}

func (b *batch) readTimestamp() hlc.Timestamp {
	if txn := b.txn(); txn != nil {
		return pb.ToHLC(txn.ReadTimestamp)
	}
	return pb.ToHLC(b.req.Header.Timestamp)
}

func (b *batch) writeTimestamp() hlc.Timestamp {
	if txn := b.txn(); txn != nil {
		return pb.ToHLC(txn.WriteTimestamp)
	}
	return pb.ToHLC(b.req.Header.Timestamp)
}

func (b *batch) raiseWriteTimestamp(to hlc.Timestamp) {
	if !b.writeTimestamp().Less(to) {
		return
	}
	if txn := b.txn(); txn != nil {
		txn.WriteTimestamp = pb.FromHLC(to)
	} else {
		b.req.Header.Timestamp = pb.FromHLC(to)
	}
}

func (b *batch) observed(node uint64) *pb.Timestamp { return b.txn().GetObserved()[int32(node)] }

// fixReadTimestamp settles what the batch can see.
//
// The leader's clock is ahead of every value it has. So whatever turns up later
// with a higher timestamp was written after this moment, hence after the batch's
// transaction began, and is not uncertain.
func (b *batch) fixReadTimestamp(node uint64, clock *hlc.Clock) {
	txn := b.txn()
	if txn == nil {
		if b.req.Header.Timestamp == nil {
			b.req.Header.Timestamp = pb.FromHLC(clock.Now())
		}
		return
	}
	if b.observed(node) == nil {
		if txn.Observed == nil {
			txn.Observed = make(map[int32]*pb.Timestamp)
		}
		txn.Observed[int32(node)] = pb.FromHLC(clock.Now())
	}
	if observed := b.observed(node); pb.ToHLC(observed).Less(pb.ToHLC(txn.MaxTimestamp)) {
		txn.MaxTimestamp = observed
	}
}

// raiseAboveReads moves the batch's writes past every read they would invalidate.
func (b *batch) raiseAboveReads(reads *tscache.Cache) {
	self := pb.ToTxnID(b.txn().GetId())
	for _, ru := range b.req.Requests {
		var key []byte
		switch v := ru.Value.(type) {
		case *pb.RequestUnion_Put:
			key = v.Put.Key
		case *pb.RequestUnion_Delete:
			key = v.Delete.Key
		default:
			continue
		}
		read := reads.Max(keys.Point(key))
		if read.Txn.IsZero() || read.Txn != self {
			read.Timestamp = read.Timestamp.Next()
		}
		b.raiseWriteTimestamp(read.Timestamp)
	}
}

// finish makes the successful batch known to others: writers have to respect its
// reads, and whoever waits for an intent it resolved can go on.
func (b *batch) finish(l *leadership) {
	read := tscache.Read{Timestamp: b.readTimestamp(), Txn: pb.ToTxnID(b.txn().GetId())}
	for _, ru := range b.req.Requests {
		if span, ok := readSpan(ru); ok {
			l.reads.Add(span, read)
		}
		if v := ru.GetResolveIntent(); v != nil {
			l.locks.Release(v.Key)
		}
		for _, key := range ru.GetEndTxn().GetKeys() {
			l.locks.Release(key)
		}
	}
}

// readSpan returns the keys a request reads, or false if it is not a read.
func readSpan(ru *pb.RequestUnion) (keys.Span, bool) {
	switch v := ru.Value.(type) {
	case *pb.RequestUnion_Get:
		return keys.Point(v.Get.Key), true
	case *pb.RequestUnion_Scan:
		return keys.Span{Start: v.Scan.StartKey, End: v.Scan.EndKey}, true
	case *pb.RequestUnion_Refresh:
		return keys.Span{Start: v.Refresh.StartKey, End: v.Refresh.EndKey}, true
	default:
		return keys.Span{}, false
	}
}

// accesses lists the keys whose state decides the outcome of the batch, or is
// changed by it.
func (b *batch) accesses() []concurrency.Access {
	record := func(txnID []byte) keys.Span { return keys.Point(keys.TxnRecord(txnID)) }
	var out []concurrency.Access
	if b.txn().GetActiveSince() != nil {
		out = append(out, concurrency.Access{Span: record(b.txn().Id)})
	}
	for _, ru := range b.req.Requests {
		write := func(span keys.Span) { out = append(out, concurrency.Access{Span: span, Write: true}) }
		switch v := ru.Value.(type) {
		case *pb.RequestUnion_Put:
			write(keys.Point(v.Put.Key))
		case *pb.RequestUnion_Delete:
			write(keys.Point(v.Delete.Key))
		case *pb.RequestUnion_ResolveIntent:
			write(keys.Point(v.ResolveIntent.Key))
		case *pb.RequestUnion_PushTxn:
			write(record(v.PushTxn.GetIntent().GetTxnId()))
		case *pb.RequestUnion_EndTxn:
			write(record(b.txn().GetId()))
			for _, key := range v.EndTxn.Keys {
				write(keys.Point(key))
			}
		case *pb.RequestUnion_HeartbeatTxn, *pb.RequestUnion_RemoveTxn:
			write(record(b.txn().GetId()))
		default:
			if span, ok := readSpan(ru); ok {
				out = append(out, concurrency.Access{Span: span})
			}
		}
	}
	return out
}
