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
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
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

// proposal asks the Ready loop to replicate a command. The loop calls done exactly
// once, unless the replica stops first.
type proposal struct {
	// leadership is the one the proposer relied on when it checked the command
	// against concurrent requests. Under any other, that check is worth nothing.
	leadership *leadership
	data       []byte
	done       func(*pb.BatchResponse, error)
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
	term uint64
	done func(*pb.BatchResponse, error)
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
	// elsewhere. The server layer maps it to a typed pb.NotLeaderError with the
	// leader's address.
	ErrNotLeader = raft.ErrNotLeader
	// ErrAmbiguous means the command may or may not have been applied.
	ErrAmbiguous = errors.New("command outcome is unknown")
	errStopped   = errors.New("replica stopped")
)

// Replica is one member of a Raft group. It runs the Ready loop, which persists log
// entries, sends messages to peers and applies committed commands to the engine,
// and, while it leads the group, serves requests; see Send.
type Replica struct {
	id      uint64
	rn      *raft.RawNode
	storage *raft.LSMLogStorage
	engine  storage.Engine
	clock   *hlc.Clock

	propc    chan proposal
	readc    chan readRequest
	stepc    chan raft.Message
	snapc    chan snapshotRequest
	appliedc chan appliedQuery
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

	leadID  atomic.Uint64              // the leader as far as this replica knows, or 0
	leading atomic.Pointer[leadership] // non-nil while that is this replica

	ctx    context.Context // canceled by Stop, with errStopped as cause
	cancel context.CancelCauseFunc
	loop   sync.WaitGroup // the run() goroutine
}

// NewReplica constructs a Replica. sendFn delivers outbound messages.
func NewReplica(id uint64, rn *raft.RawNode, logStorage *raft.LSMLogStorage,
	engine storage.Engine, clock *hlc.Clock, sendFn func([]raft.Message)) *Replica {
	r := &Replica{
		id:       id,
		rn:       rn,
		storage:  logStorage,
		engine:   engine,
		clock:    clock,
		propc:    make(chan proposal, 64),
		readc:    make(chan readRequest, 64),
		stepc:    make(chan raft.Message, 64),
		snapc:    make(chan snapshotRequest),
		appliedc: make(chan appliedQuery),
		ticker:   time.NewTicker(tickInterval),
		pending:  make(map[uint64]pendingProposal),
		sendFn:   sendFn,

		checkingReads: make(map[uint64][]readRequest),
	}
	r.ctx, r.cancel = context.WithCancelCause(context.Background())
	return r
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
	r.cancel(errStopped)
	r.ticker.Stop()
}

// Lead returns the current leader ID as seen by this replica.
// Safe to call from any goroutine.
func (r *Replica) Lead() uint64 { return r.leadID.Load() }

// propose replicates cmd and returns what settle makes of its outcome.
//
// settle runs as soon as the outcome is known, whether or not anyone is still
// waiting for it. If ctx ends first, the command may still be applied later.
func (r *Replica) propose(ctx context.Context, l *leadership, cmd *pb.Command,
	settle func(*pb.BatchResponse, error) outcome) outcome {
	data, err := proto.Marshal(cmd)
	if err != nil {
		return settle(nil, err)
	}
	settled := make(chan outcome, 1)
	p := proposal{leadership: l, data: data, done: func(resp *pb.BatchResponse, err error) {
		settled <- settle(resp, err)
	}}
	select {
	case r.propc <- p:
	case <-ctx.Done():
		return settle(nil, ctx.Err())
	case <-r.ctx.Done():
		return settle(nil, errStopped)
	}
	select {
	case out := <-settled:
		return out
	case <-ctx.Done():
		return outcome{err: ctx.Err()}
	case <-r.ctx.Done():
		return outcome{err: errStopped}
	}
}

// ReadBarrier blocks until reading this replica's engine is linearizable: the
// state then reflects every command acknowledged, by any node, before the call.
// See raft.RawNode.ReadIndex for why the leader has to ask.
func (r *Replica) ReadBarrier(ctx context.Context) error {
	if r.leadID.Load() != r.id {
		return ErrNotLeader
	}
	doneCh := make(chan error, 1) // buffered: the loop must not block on us
	select {
	case r.readc <- readRequest{doneCh: doneCh}:
	case <-ctx.Done():
		return ctx.Err()
	case <-r.ctx.Done():
		return errStopped
	}
	select {
	case err := <-doneCh:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-r.ctx.Done():
		return errStopped
	}
}

// Step delivers an inbound Raft message from a peer.
//
// Messages carry the sender's clock, and this replica's clock moves past it. A new
// leader depends on that. Its predecessor could only answer reads with the consent
// of a quorum, and only received the votes of a quorum itself; so some voter took
// part in both. Hence its clock is ahead of every timestamp that was read, and of
// every one that was written, under any earlier leader.
func (r *Replica) Step(msg raft.Message) {
	r.clock.Update(msg.Clock)
	select {
	case r.stepc <- msg:
	default:
		log.Printf("replica %d: stepc full, dropping message type=%d", r.id, msg.Type)
	}
}

// run is the Ready loop. Whatever has piled up while it was busy it takes in one go:
// each round costs several disk writes, no matter how much work they are for.
func (r *Replica) run() {
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-r.ticker.C:
			r.rn.Tick()
		case prop := <-r.propc:
			group := []proposal{prop}
			for len(r.propc) > 0 {
				group = append(group, <-r.propc)
			}
			r.appendProposals(group)
		case read := <-r.readc:
			r.queuedReads = append(r.queuedReads, read)
			for len(r.readc) > 0 {
				r.queuedReads = append(r.queuedReads, <-r.readc)
			}
		case msg := <-r.stepc:
			r.rn.Step(msg)
			for len(r.stepc) > 0 {
				r.rn.Step(<-r.stepc)
			}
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
	r.leading.Store(nil)
	r.leadID.Store(0)
	r.signalStop()
}

func (r *Replica) appendProposals(group []proposal) {
	var accepted []proposal
	var commands [][]byte
	for _, p := range group {
		if p.leadership != r.leading.Load() {
			p.done(nil, ErrNotLeader)
			continue
		}
		accepted = append(accepted, p)
		commands = append(commands, p.data)
	}
	if len(accepted) == 0 {
		return
	}
	first, term, err := r.rn.Propose(commands...)
	for i, p := range accepted {
		if err != nil {
			p.done(nil, err)
			continue
		}
		index := first + uint64(i)
		if old, ok := r.pending[index]; ok {
			old.done(nil, ErrNotLeader) // overwritten: we lost and regained leadership
		}
		r.pending[index] = pendingProposal{term: term, done: p.done}
	}
}

// updateLeadership starts or ends this replica's term as leader.
func (r *Replica) updateLeadership(s raft.SoftState) {
	switch l := r.leading.Load(); {
	case s.RaftState == raft.StateLeader && l == nil:
		r.leading.Store(newLeadership(r.ctx, r.rn.Term(), r.clock.Now()))
	case s.RaftState != raft.StateLeader:
		r.leading.Store(nil)
		if l != nil {
			l.end(ErrNotLeader)
		}
		r.failReads(ErrNotLeader)
	}
	r.leadID.Store(s.Lead)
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

	if rd.SoftState != nil {
		r.updateLeadership(*rd.SoftState)
	}

	// All that has to be stored goes into one atomic write, so a crash cannot expose
	// anything in between, and the disk is waited for at most once.
	// Only a snapshot goes first, because entries are applied on top of it.
	if !rd.Snapshot.IsEmpty() {
		if err := r.installSnapshot(rd.HardState, rd.Snapshot); err != nil {
			return fmt.Errorf("install snapshot at index %d: %w", rd.Snapshot.Metadata.Index, err)
		}
	}
	b := r.engine.NewBatch()
	if err := r.storage.StageReady(b, rd); err != nil {
		return err
	}
	answer, err := r.apply(b, rd.CommittedEntries)
	if err != nil {
		return fmt.Errorf("apply: %w", err)
	}
	r.sendMessages(rd.Messages, true)
	commit := b.CommitNoSync
	if rd.MustSync {
		commit = b.Commit
	}
	if err := commit(); err != nil {
		return err
	}
	r.sendMessages(rd.Messages, false)
	answer()
	r.rn.Advance(rd)
	r.releaseReads(rd.ReadStates)

	// Bound the log: snapshot past the threshold and truncate up to the safe
	// point. Runs after Advance so it reads the post-Advance applied watermark.
	r.maybeSnapshotAndCompact()
	return nil
}

// sendMessages sends those of msgs that precede the sync, or the others.
func (r *Replica) sendMessages(msgs []raft.Message, precedingSync bool) {
	var out []raft.Message
	now := r.clock.Now()
	for _, m := range msgs {
		if m.PrecedesSync() == precedingSync {
			m.Clock = now
			out = append(out, m)
		}
	}
	if len(out) > 0 {
		r.sendFn(out)
	}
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
// leader's snapshot in one atomic write.
func (r *Replica) installSnapshot(hs raft.HardState, snap raft.Snapshot) error {
	b := r.engine.NewBatch()
	if err := stageClearStateMachine(r.engine, b); err != nil {
		return fmt.Errorf("clear: %w", err)
	}
	if err := stageEngineSnapshot(b, snap.Data); err != nil {
		return err
	}
	if err := r.storage.StageSnapshot(b, hs, snap); err != nil {
		return err
	}
	if err := b.Commit(); err != nil {
		return err
	}
	r.noteSnapshot(snap)
	log.Printf("replica %d: installed snapshot at index %d term %d (%d bytes)",
		r.id, snap.Metadata.Index, snap.Metadata.Term, len(snap.Data))

	// The snapshot skips over individual entries, so whether a command we
	// proposed at one of these indexes was committed can no longer be known.
	for index, p := range r.pending {
		if index <= snap.Metadata.Index {
			p.done(nil, ErrAmbiguous)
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
	case <-r.ctx.Done():
		return raft.SnapshotMetadata{}, errStopped
	}
	select {
	case resp := <-respC:
		return resp.meta, resp.err
	case <-r.ctx.Done():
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
	case <-r.ctx.Done():
		return 0
	}
	select {
	case v := <-respC:
		return v
	case <-r.ctx.Done():
		return 0
	}
}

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
	data, err := serializeEngineState(r.engine)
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

// apply works out what committed entries do to the state machine and adds it to b,
// together with the new applied index. So a crash can neither skip nor repeat an
// entry. Once b is committed, answer must be called to tell the proposers.
//
// The returned error means that the entries could not be applied at all, while other
// replicas may have applied them. A command that is itself invalid is reported to
// the proposer instead, because every replica rejects it alike.
func (r *Replica) apply(b storage.Batch, entries []raft.Entry) (answer func(), _ error) {
	if len(entries) == 0 {
		return func() {}, nil
	}
	state := lsm.NewWriteBuffer(r.engine)
	resps := make([]*pb.BatchResponse, len(entries))
	for i, entry := range entries {
		r.logBytes += len(entry.Data)
		if len(entry.Data) == 0 {
			continue // a new leader's first entry
		}
		var cmd pb.Command
		if err := proto.Unmarshal(entry.Data, &cmd); err != nil {
			return nil, fmt.Errorf("decode command at index %d: %w", entry.Index, err)
		}
		changes := lsm.NewWriteBuffer(state)
		resp, err := evaluate(changes, &cmd)
		if err != nil {
			return nil, fmt.Errorf("execute command at index %d: %w", entry.Index, err)
		}
		resps[i] = resp
		if resp.Error == nil {
			group := state.NewBatch()
			changes.StageInto(group)
			if err := group.Commit(); err != nil {
				return nil, err
			}
		}
	}
	state.StageInto(b)
	raft.StageApplied(b, entries[len(entries)-1].Index)
	return func() { r.answer(entries, resps) }, nil
}

// answer tells the proposers of entries, which have just been applied, about the
// outcome.
func (r *Replica) answer(entries []raft.Entry, resps []*pb.BatchResponse) {
	for i, entry := range entries {
		if p, ok := r.pending[entry.Index]; ok && p.term == entry.Term {
			p.done(resps[i], nil)
			delete(r.pending, entry.Index)
		}
	}
	// Terms never decrease along the log. So a command of an earlier term that has
	// not been applied by now has been overwritten.
	term := entries[len(entries)-1].Term
	for index, p := range r.pending {
		if p.term < term {
			p.done(nil, ErrNotLeader)
			delete(r.pending, index)
		}
	}
	if l := r.leading.Load(); l != nil && l.term == term {
		l.becomeReady()
	}
}
