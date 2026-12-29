package kvserver

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/raft"
	"github.com/duchm1606/ducklingdb/internal/storage"
	"github.com/duchm1606/ducklingdb/internal/storage/lsm"
	"google.golang.org/protobuf/proto"
)

const tickInterval = 10 * time.Millisecond

// snapshotThreshold is the fewest applied entries beyond the log's start that
// justify a snapshot. On top of it, the entries applied since the last snapshot
// must add up to at least that snapshot's size. A snapshot copies the entire
// state machine, so taking one every fixed number of writes would make each
// write slower as the data grows; waiting for as many bytes of log as the
// snapshot costs keeps the overhead proportional to what is written.
const snapshotThreshold uint64 = 8

type proposalMsg struct {
	data   []byte
	doneCh chan error
}

// snapshotRequest asks the Ready loop to create a snapshot on the caller's
// behalf. Snapshotting reads the RawNode, the log storage and the engine — all
// of which run() mutates — so it must execute on the run() goroutine rather
// than the caller's.
//
// The request carries no index: the loop picks the applied watermark itself.
// Letting the caller supply one made the snapshot's label and its contents
// disagree — see CreateSnapshot.
type snapshotRequest struct {
	respC chan snapshotResponse
}

type snapshotResponse struct {
	meta raft.SnapshotMetadata
	err  error
}

// appliedQuery asks the Ready loop for its applied watermark. Served on the
// loop so the answer is a real read of rn.Applied() rather than a mirror that
// can lag it.
type appliedQuery struct {
	respC chan uint64
}

// pendingProposal is a command in the log whose proposer is waiting. The term
// identifies it: if a different term commits at the same index, the command was
// overwritten and will never be applied.
type pendingProposal struct {
	term   uint64
	doneCh chan error
}

// readRequest asks the Ready loop to confirm that local state is current enough
// to serve a linearizable read.
type readRequest struct {
	doneCh chan error
}

// readBatch is a group of reads sharing one leadership check, waiting for the
// state machine to apply index.
type readBatch struct {
	index uint64
	reads []readRequest
}

var (
	// ErrNotLeader means this replica cannot serve the request, and that a
	// rejected command was not and will not be applied, so it is safe to retry
	// elsewhere. The server layer maps it to a typed pb.NotLeaderError (with the
	// leader's address) so both the Batch and ExecSQL entry points surface the
	// same redirect shape.
	ErrNotLeader = raft.ErrNotLeader
	// ErrAmbiguous means the command may or may not have been applied.
	ErrAmbiguous = errors.New("command outcome is unknown")
	errStopped   = errors.New("replica stopped")
)

// RequestError is a deterministic, per-request failure produced while applying
// a command — a write-intent conflict, an unknown request type, and so on.
//
// Every replica applies the same committed entry and reaches the same outcome,
// so this is a client-level error, not divergence. It is reported to the
// proposer and deliberately not counted by ApplyErrorCount.
type RequestError struct{ Message string }

func (e *RequestError) Error() string { return e.Message }

// Replica owns a RawNode and runs the Raft Ready loop.
// It persists log entries, sends messages to peers, and applies
// committed entries to the MVCC engine via BatchHandler.
type Replica struct {
	id      uint64
	rn      *raft.RawNode
	storage *raft.LSMLogStorage
	batch   *BatchHandler

	propc    chan proposalMsg
	readc    chan readRequest
	stepc    chan raft.Message
	snapc    chan snapshotRequest
	appliedc chan appliedQuery
	stopc    chan struct{}
	ticker   *time.Ticker

	// Touched only on the run() goroutine.
	pending        map[uint64]pendingProposal // by log index
	queuedReads    []readRequest              // not yet part of a leadership check
	checkingReads  map[uint64][]readRequest   // by ReadState.Seq
	confirmedReads []readBatch                // waiting for apply, in index order

	// lastSnapIndex is the index of the most recent snapshot this replica has
	// created or installed. Tracked in-process (rather than read from storage
	// every cycle, which would deserialize the whole snapshot) so the Ready
	// loop can decide truncation cheaply. Touched only on the run() goroutine.
	lastSnapIndex uint64
	lastSnapBytes int // size of that snapshot; 0 if unknown after a restart
	logBytes      int // command bytes applied since then

	// sendFn delivers outbound Raft messages.
	// In production: sendFn sends via gRPC. In tests: delivers in-process.
	sendFn func([]raft.Message)

	// leadID caches the current leader ID from SoftState, updated only inside
	// the run() goroutine. Reads from other goroutines use atomic loads to
	// avoid data races with the concurrent write in handleReady().
	leadID atomic.Uint64

	// applyErrs counts entries that failed to apply because of an apply-machinery
	// failure. Any non-zero value means this replica may have diverged from its
	// peers. Deterministic per-request failures are excluded — see RequestError.
	applyErrs atomic.Uint64

	stopOnce sync.Once      // guards closing stopc
	loop     sync.WaitGroup // the run() goroutine
}

// NewReplica constructs a Replica. sendFn delivers outbound messages.
func NewReplica(id uint64, rn *raft.RawNode, storage *raft.LSMLogStorage,
	batch *BatchHandler, sendFn func([]raft.Message)) *Replica {
	return &Replica{
		id:       id,
		rn:       rn,
		storage:  storage,
		batch:    batch,
		propc:    make(chan proposalMsg, 16),
		readc:    make(chan readRequest, 64),
		stepc:    make(chan raft.Message, 64),
		snapc:    make(chan snapshotRequest),
		appliedc: make(chan appliedQuery),
		stopc:    make(chan struct{}),
		ticker:   time.NewTicker(tickInterval),
		pending:  make(map[uint64]pendingProposal),
		sendFn:   sendFn,

		checkingReads: make(map[uint64][]readRequest),
	}
}

// Start begins the Ready loop goroutine.
//
// The ticker is created in NewReplica, not here: Stop() reads r.ticker, and a
// Replica can now be started from one goroutine (the peer-resolution retry) and
// stopped from another (Node.Stop), which raced on that field. Creating it at
// construction also means Stop() is safe on a Replica that was never started.
func (r *Replica) Start() {
	r.loop.Go(r.run)
}

// Stop shuts down the Ready loop and waits for it to finish, after which the
// engine may be closed. Safe to call multiple times.
func (r *Replica) Stop() {
	r.signalStop()
	r.loop.Wait()
}

func (r *Replica) signalStop() {
	r.stopOnce.Do(func() {
		close(r.stopc)
		r.ticker.Stop()
	})
}

// Lead returns the current leader ID as seen by this replica.
// Safe to call from any goroutine.
func (r *Replica) Lead() uint64 { return r.leadID.Load() }

// Propose submits a command and blocks until it is committed and applied.
//
// ErrNotLeader guarantees the command had no effect. If the context expires or
// the replica stops while waiting, the command may still be applied later.
func (r *Replica) Propose(ctx context.Context, data []byte) error {
	if r.leadID.Load() != r.id {
		return ErrNotLeader
	}
	doneCh := make(chan error, 1)
	return submit(ctx, r, r.propc, proposalMsg{data: data, doneCh: doneCh}, doneCh)
}

// ReadBarrier blocks until reading this replica's engine is linearizable: the
// state then reflects every command acknowledged, by any node, before the call.
// See raft.RawNode.ReadIndex for why the leader has to ask.
func (r *Replica) ReadBarrier(ctx context.Context) error {
	if r.leadID.Load() != r.id {
		return ErrNotLeader
	}
	doneCh := make(chan error, 1)
	return submit(ctx, r, r.readc, readRequest{doneCh: doneCh}, doneCh)
}

// submit hands msg to the Ready loop and waits for its answer on doneCh, which
// must be buffered so the loop never blocks on a caller that has given up.
func submit[T any](ctx context.Context, r *Replica, c chan<- T, msg T, doneCh <-chan error) error {
	select {
	case c <- msg:
	case <-ctx.Done():
		return ctx.Err()
	case <-r.stopc:
		return errStopped
	}
	select {
	case err := <-doneCh:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-r.stopc:
		return errStopped
	}
}

// Step delivers an inbound Raft message from a peer.
func (r *Replica) Step(msg raft.Message) {
	select {
	case r.stepc <- msg:
	default:
		log.Printf("replica %d: stepc full, dropping message type=%d", r.id, msg.Type)
	}
}

func (r *Replica) run() {
	for {
		select {
		case <-r.stopc:
			return
		case <-r.ticker.C:
			r.rn.Tick()
		case prop := <-r.propc:
			r.propose(prop)
		case read := <-r.readc:
			r.queuedReads = append(r.queuedReads, read)
			for len(r.readc) > 0 { // share one leadership check
				r.queuedReads = append(r.queuedReads, <-r.readc)
			}
		case msg := <-r.stepc:
			r.rn.Step(msg)
		case req := <-r.snapc:
			meta, err := r.createSnapshotOnLoop()
			req.respC <- snapshotResponse{meta: meta, err: err}
		case q := <-r.appliedc:
			q.respC <- r.rn.Applied()
		}
		r.startQueuedReads()
		if err := r.handleReady(); err != nil {
			r.halt(err)
			return
		}
	}
}

// halt takes the replica out of service after a failure to persist Raft state.
// Continuing would mean voting, acknowledging or applying on the basis of state
// that is not on disk, which can lose committed writes for the whole group. A
// stopped replica only costs its group one member.
func (r *Replica) halt(err error) {
	log.Printf("replica %d: HALTED, no longer participating in Raft: %v", r.id, err)
	r.leadID.Store(0)
	r.signalStop()
}

func (r *Replica) propose(prop proposalMsg) {
	index, term, err := r.rn.Propose(prop.data)
	if err != nil {
		prop.doneCh <- err
		return
	}
	if old, ok := r.pending[index]; ok {
		old.doneCh <- ErrNotLeader // overwritten: we lost and regained leadership
	}
	r.pending[index] = pendingProposal{term: term, doneCh: prop.doneCh}
}

// startQueuedReads begins a leadership check covering every queued read. Right
// after an election the leader cannot answer yet; the reads then stay queued
// until its first entry commits.
func (r *Replica) startQueuedReads() {
	if len(r.queuedReads) == 0 {
		return
	}
	seq, err := r.rn.ReadIndex()
	switch {
	case err == nil:
		r.checkingReads[seq] = r.queuedReads
		r.queuedReads = nil
	case !errors.Is(err, raft.ErrLeaderNotReady):
		finishReads(r.queuedReads, err)
		r.queuedReads = nil
	}
}

// releaseReads completes confirmed reads the state machine has caught up with.
func (r *Replica) releaseReads(states []raft.ReadState) {
	for _, rs := range states {
		r.confirmedReads = append(r.confirmedReads, readBatch{rs.Index, r.checkingReads[rs.Seq]})
		delete(r.checkingReads, rs.Seq)
	}
	for len(r.confirmedReads) > 0 && r.confirmedReads[0].index <= r.rn.Applied() {
		finishReads(r.confirmedReads[0].reads, nil)
		r.confirmedReads = r.confirmedReads[1:]
	}
}

// failReads rejects reads whose leadership check can no longer complete.
func (r *Replica) failReads(err error) {
	finishReads(r.queuedReads, err)
	r.queuedReads = nil
	for _, reads := range r.checkingReads {
		finishReads(reads, err)
	}
	clear(r.checkingReads)
}

func finishReads(reads []readRequest, err error) {
	for _, read := range reads {
		read.doneCh <- err
	}
}

// handleReady carries out one round of work for the RawNode. An error means
// Raft state could not be persisted; nothing after the failed step has happened.
func (r *Replica) handleReady() error {
	if !r.rn.HasReady() {
		return nil
	}
	rd := r.rn.Ready()

	// Cache the leader ID atomically so Propose() and external callers can
	// read it from any goroutine without racing against this write.
	if rd.SoftState != nil {
		r.leadID.Store(rd.SoftState.Lead)
		if rd.SoftState.RaftState != raft.StateLeader {
			r.failReads(ErrNotLeader)
		}
	}

	// 1. Persist HardState
	if !raft.IsEmptyHardState(rd.HardState) {
		if err := r.storage.SaveHardState(rd.HardState); err != nil {
			return fmt.Errorf("save HardState: %w", err)
		}
	}

	// 2. Install snapshot if one is pending.
	// Order matters: snapshot before entries — the snapshot represents state
	// up through some index, and any unstable entries above it are layered on
	// top by Raft's normal append path.
	if !rd.Snapshot.IsEmpty() {
		if err := r.installSnapshot(rd.Snapshot); err != nil {
			return fmt.Errorf("install snapshot at index %d: %w", rd.Snapshot.Metadata.Index, err)
		}
		log.Printf("replica %d: installed snapshot at index %d term %d (%d bytes)",
			r.id, rd.Snapshot.Metadata.Index, rd.Snapshot.Metadata.Term,
			len(rd.Snapshot.Data))
	}

	// 3. Persist Entries
	if err := r.storage.AppendEntries(rd.Entries); err != nil {
		return fmt.Errorf("append entries: %w", err)
	}

	// 4. Send messages to peers
	if len(rd.Messages) > 0 {
		r.sendFn(rd.Messages)
	}

	// 5. Apply committed entries
	for _, entry := range rd.CommittedEntries {
		if err := r.applyEntry(entry); err != nil {
			return fmt.Errorf("apply entry %d: %w", entry.Index, err)
		}
	}

	// 6. Advance
	r.rn.Advance(rd)
	r.releaseReads(rd.ReadStates)

	// 7. Bound the log: snapshot past the threshold and truncate up to the safe
	// point. Runs after Advance so it reads the post-Advance applied watermark.
	r.maybeSnapshotAndCompact()
	return nil
}

// maybeSnapshotAndCompact bounds Raft log growth. Once more than
// snapshotThreshold applied entries have accumulated beyond the log's start it
// captures a snapshot at the applied watermark; then, every cycle, it truncates
// the log up to CompactableIndex — which may stop short of the snapshot when a
// lagging follower still needs earlier entries. Re-running the truncation each
// cycle means the log shrinks as soon as that follower is caught up (via the
// MsgSnap that sendAppend ships it).
func (r *Replica) maybeSnapshotAndCompact() {
	applied := r.rn.Applied()
	first, err := r.storage.FirstIndex()
	if err != nil {
		return
	}
	// Capture a fresh snapshot once enough entries have piled up beyond the log
	// start, and only if we do not already have one at this watermark.
	if applied > r.lastSnapIndex && applied+1 >= first+snapshotThreshold && r.logBytes >= r.lastSnapBytes {
		if _, err := r.createSnapshotOnLoop(); err != nil {
			log.Printf("replica %d: auto-snapshot at applied %d: %v", r.id, applied, err)
		}
	}
	// Advance truncation toward the safe point. A snapshot may have been
	// created earlier, and a lagging follower may have just acked one.
	if r.lastSnapIndex == 0 {
		return
	}
	compactTo := r.rn.CompactableIndex(r.lastSnapIndex)
	if compactTo+1 > first {
		if err := r.storage.Compact(compactTo); err != nil {
			log.Printf("replica %d: compact to %d: %v", r.id, compactTo, err)
		}
	}
}

// noteSnapshot records that snap is now the most recent snapshot.
func (r *Replica) noteSnapshot(snap raft.Snapshot) {
	r.lastSnapIndex = snap.Metadata.Index
	r.lastSnapBytes = len(snap.Data)
	r.logBytes = 0
}

// installSnapshot replaces this replica's state machine and Raft log with the
// leader's snapshot in one atomic batch, so there is no intermediate state for a
// crash to expose.
func (r *Replica) installSnapshot(snap raft.Snapshot) error {
	eng := r.batch.Engine()
	b := eng.NewBatch()
	if err := stageClearStateMachine(eng, b); err != nil {
		return fmt.Errorf("clear: %w", err)
	}
	if err := stageEngineSnapshot(b, snap.Data); err != nil {
		return err
	}
	if err := r.storage.InstallSnapshot(b, snap); err != nil {
		return err
	}
	r.noteSnapshot(snap)

	// The snapshot skips over individual entries, so whether a command we
	// proposed at one of these indexes was committed can no longer be known.
	for index, p := range r.pending {
		if index <= snap.Metadata.Index {
			p.doneCh <- ErrAmbiguous
			delete(r.pending, index)
		}
	}
	return nil
}

// CreateSnapshot captures the current state of the engine as a Raft snapshot
// and returns the snapshot's metadata.
//
// Concurrency: the work runs on the run() goroutine, not the caller's. It reads
// the RawNode, the log storage and the engine, all of which the Ready loop
// mutates; doing it inline on the caller's goroutine is a data race, which the
// race detector reported as RawNode.Applied racing RaftLog.appliedTo.
//
// The applied index is chosen *on the loop*, which is what makes the snapshot's
// label agree with its contents. An earlier version took the index as a
// parameter, so callers read the watermark on their own goroutine and passed it
// in; the loop could then apply further entries before serializing, producing a
// snapshot labelled index N whose data reflected N+k. On install the receiver
// set applied = N and re-applied N+1…N+k over state that already contained
// them. That was masked only by MVCC apply happening to be idempotent.
func (r *Replica) CreateSnapshot() (raft.SnapshotMetadata, error) {
	respC := make(chan snapshotResponse, 1)
	select {
	case r.snapc <- snapshotRequest{respC: respC}:
	case <-r.stopc:
		return raft.SnapshotMetadata{}, errStopped
	}
	select {
	case resp := <-respC:
		return resp.meta, resp.err
	case <-r.stopc:
		return raft.SnapshotMetadata{}, errStopped
	}
}

// AppliedIndex returns the RawNode's applied watermark, read on the run()
// goroutine. Safe from any goroutine; reading r.rn.Applied() directly is not.
//
// This is a request on the loop rather than an atomic mirror updated at the end
// of handleReady: a mirror reports 0 on a restarted-but-idle replica whose
// durable applied index is non-zero, and lags mid-cycle.
func (r *Replica) AppliedIndex() uint64 {
	respC := make(chan uint64, 1)
	select {
	case r.appliedc <- appliedQuery{respC: respC}:
	case <-r.stopc:
		return 0
	}
	select {
	case v := <-respC:
		return v
	case <-r.stopc:
		return 0
	}
}

// ApplyErrorCount returns how many committed entries failed to apply on this
// replica because of an apply-machinery failure (a malformed entry, an engine
// error). Non-zero means this replica may have diverged from its peers.
//
// Deterministic per-request failures are not counted here: see RequestError.
func (r *Replica) ApplyErrorCount() uint64 { return r.applyErrs.Load() }

// createSnapshotOnLoop performs the snapshot. It must only be called from
// run(), and it reads the applied watermark itself so the snapshot's index and
// its data are taken at the same instant.
func (r *Replica) createSnapshotOnLoop() (raft.SnapshotMetadata, error) {
	appliedIndex := r.rn.Applied()
	term, err := r.rn.LogTerm(appliedIndex)
	if err != nil {
		return raft.SnapshotMetadata{}, fmt.Errorf("snapshot: term for index %d: %w",
			appliedIndex, err)
	}
	data, err := serializeEngineState(r.batch.Engine())
	if err != nil {
		return raft.SnapshotMetadata{}, err
	}
	snap := raft.Snapshot{
		Metadata: raft.SnapshotMetadata{Index: appliedIndex, Term: term},
		Data:     data,
	}
	if err := r.storage.SaveSnapshot(snap); err != nil {
		return raft.SnapshotMetadata{}, fmt.Errorf("snapshot: save: %w", err)
	}
	r.noteSnapshot(snap)
	// Truncate only up to the safe point, not blindly to appliedIndex. If a
	// follower still needs entries at or below appliedIndex and has not yet
	// received a snapshot, CompactableIndex caps truncation at its match so it
	// retains a log fallback — see RawNode.CompactableIndex. On a single node
	// or a follower this equals appliedIndex, so behaviour there is unchanged.
	compactTo := r.rn.CompactableIndex(appliedIndex)
	if err := r.storage.Compact(compactTo); err != nil {
		return raft.SnapshotMetadata{}, fmt.Errorf("snapshot: compact: %w", err)
	}
	return snap.Metadata, nil
}

// applyEntry applies one committed entry to the state machine and answers its
// proposer, if that is us.
//
// The command's writes and the applied index are committed in one batch. That
// makes a command atomic (one that fails halfway leaves nothing behind), means a
// crash can neither skip nor repeat an entry, and costs a single fsync however
// many keys the command touches. The last point matters for more than speed:
// this runs on the Ready loop, and while it waits for the disk the leader sends
// no heartbeats.
//
// The returned error means the batch could not be written. A command that is
// itself invalid is reported to the proposer instead, because every replica
// reaches the same verdict.
func (r *Replica) applyEntry(entry raft.Entry) error {
	eng := r.batch.Engine()
	b := eng.NewBatch()
	var result error
	if len(entry.Data) > 0 {
		buf := lsm.NewWriteBuffer(eng)
		if result = r.evaluate(entry, buf); result == nil {
			buf.StageInto(b)
		}
	}
	raft.StageApplied(b, entry.Index)
	if err := b.Commit(); err != nil {
		return err
	}
	r.logBytes += len(entry.Data)

	if p, ok := r.pending[entry.Index]; ok {
		if p.term != entry.Term {
			result = ErrNotLeader // a later leader's entry took our slot
		}
		p.doneCh <- result
		delete(r.pending, entry.Index)
	}
	return nil
}

// evaluate runs the command in entry against eng.
func (r *Replica) evaluate(entry raft.Entry, eng storage.Engine) error {
	var req pb.BatchRequest
	if err := proto.Unmarshal(entry.Data, &req); err != nil {
		return r.applyFailed(entry, err)
	}
	r.batch.observe(&req)
	resp, err := NewBatchHandler(eng, r.batch.clock).Batch(context.Background(), &req)
	if err != nil {
		return r.applyFailed(entry, err)
	}
	if resp.Error != nil {
		return &RequestError{Message: resp.Error.Message}
	}
	return nil
}

// applyFailed counts and logs a failure of the apply machinery, as opposed to a
// rejected request. Its peers may have applied the entry, so this replica may
// now differ from them; on a follower nobody is waiting for the error, which is
// why it is logged loudly.
func (r *Replica) applyFailed(entry raft.Entry, err error) error {
	r.applyErrs.Add(1)
	log.Printf("replica %d: APPLY FAILED (state machine may have diverged): entry %d: %v", r.id, entry.Index, err)
	return err
}
