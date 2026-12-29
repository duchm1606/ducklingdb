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

// proposal asks the Ready loop to replicate a command. The loop calls done exactly
// once, unless the replica stops first.
type proposal struct {
	// leadership is the one the proposer relied on when it checked the command
	// against concurrent requests. Under any other, that check is worth nothing.
	leadership *leadership
	data       []byte
	done       func(*pb.BatchResponse, error)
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
	// elsewhere.
	ErrNotLeader = raft.ErrNotLeader
	// ErrAmbiguous means the command may or may not have been applied.
	ErrAmbiguous = errors.New("command outcome is unknown")
	errStopped   = errors.New("replica stopped")
)

// Replica is one member of a range's Raft group. It runs the Ready loop, which persists
// log entries, sends messages to the other members and applies committed commands to the
// engine, and, while it leads the group, serves requests; see Send.
type Replica struct {
	store   *Store
	rangeID int64
	id      uint64 // in the Raft group
	rn      *raft.RawNode
	log     *raft.LogStorage

	propc     chan proposal
	readc     chan readRequest
	stepc     chan *pb.RaftMessage
	snapshotc chan *incomingSnapshot
	sentc     chan sentSnapshot
	callc     chan func() // see inLoop

	// Touched only by the loop.
	pending        map[uint64]pendingProposal // by log index
	queuedReads    []readRequest              // not yet part of a leadership check
	checkingReads  map[uint64][]readRequest   // by ReadState.Seq
	confirmedReads []readBatch                // waiting for apply, in index order
	nodes          map[uint64]int32           // where members of the group are
	incoming       *incomingSnapshot          // while Raft decides about it
	noSnapshotTill map[uint64]time.Time       // when a member may get the next one

	// The log is cut at an index before which all is applied, once there is enough after
	// it. So the entries to discard are those up to retained; at least retainedBytes of
	// applied ones follow.
	retained      uint64
	retainedBytes int

	desc       atomic.Pointer[pb.RangeDescriptor] // changed by the loop; see changeDescriptor
	leaderNode atomic.Int32                       // the leader as far as this replica knows, or 0
	leading    atomic.Pointer[leadership]         // non-nil while that is this replica
	written    atomic.Int64                       // bytes of all commands applied since the start

	ctx     context.Context // canceled by signalStop, with errStopped as cause
	cancel  context.CancelCauseFunc
	stopped sync.WaitGroup // the loop, and snapshots being sent
}

// newReplica returns the replica of a range that has been stored in the engine, or that
// is about to be created from a snapshot. The range may have removed it since.
func newReplica(s *Store, desc *pb.RangeDescriptor, id uint64) (*Replica, error) {
	logStorage, err := raft.OpenLogStorage(s.Engine, raftPrefix(desc.RangeId))
	if err != nil {
		return nil, err
	}
	rn, err := raft.NewRawNode(id, raftMembers(desc), logStorage)
	if err != nil {
		return nil, err
	}
	r := &Replica{
		store:     s,
		rangeID:   desc.RangeId,
		id:        id,
		rn:        rn,
		log:       logStorage,
		propc:     make(chan proposal, 64),
		readc:     make(chan readRequest, 64),
		stepc:     make(chan *pb.RaftMessage, 256),
		snapshotc: make(chan *incomingSnapshot),
		sentc:     make(chan sentSnapshot),
		callc:     make(chan func()),
		pending:   make(map[uint64]pendingProposal),

		checkingReads:  make(map[uint64][]readRequest),
		nodes:          make(map[uint64]int32),
		noSnapshotTill: make(map[uint64]time.Time),
		retained:       rn.Applied(),
	}
	r.desc.Store(desc)
	r.learnNodes(desc)
	r.ctx, r.cancel = context.WithCancelCause(context.Background())
	return r, nil
}

func (r *Replica) learnNodes(desc *pb.RangeDescriptor) {
	for _, m := range desc.Replicas {
		r.nodes[m.ReplicaId] = m.NodeId
	}
}

// start begins the Ready loop. If there is an initial snapshot, it comes before all else.
func (r *Replica) start(initial *incomingSnapshot) {
	r.stopped.Go(func() {
		var err error
		if initial != nil {
			err = r.receiveSnapshot(initial)
		}
		if err == nil {
			err = r.run()
		}
		if err != nil {
			r.halt(err)
		}
	})
}

func (r *Replica) signalStop() { r.cancel(errStopped) }

// Descriptor returns the descriptor of the range as far as this replica has applied the
// log. It must not be modified.
func (r *Replica) Descriptor() *pb.RangeDescriptor { return r.desc.Load() }

// ID identifies this replica in the range's Raft group. A node that leaves a range and
// comes back has another one.
func (r *Replica) ID() uint64 { return r.id }

// LeaderNode returns the node that leads the range as far as this replica knows, or 0.
func (r *Replica) LeaderNode() int32 { return r.leaderNode.Load() }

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
	if r.leading.Load() == nil {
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

// step delivers a message from another member. It never blocks.
func (r *Replica) step(m *pb.RaftMessage) {
	select {
	case r.stepc <- m:
	default: // Raft can do without
	}
}

// run is the Ready loop. Whatever has piled up while it was busy it takes in one go:
// each round costs several disk writes, no matter how much work they are for. It returns
// nil when the replica is to stop.
func (r *Replica) run() error {
	if err := r.handleAllReady(); err != nil {
		return err
	}
	if m := raftMembers(r.Descriptor()); len(m.Voters) == 1 && m.Voters[0] == r.id {
		r.rn.Campaign() // there is no one to wait for
	}
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	for {
		if err := r.handleAllReady(); err != nil {
			return err
		}
		select {
		case <-r.ctx.Done():
			return nil
		case <-ticker.C:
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
			r.stepRaft(msg)
			for len(r.stepc) > 0 {
				r.stepRaft(<-r.stepc)
			}
		case in := <-r.snapshotc:
			if err := r.receiveSnapshot(in); err != nil {
				return err
			}
		case sent := <-r.sentc:
			r.snapshotSent(sent)
		case call := <-r.callc:
			call()
		}
	}
}

func (r *Replica) handleAllReady() error {
	for r.startQueuedReads(); r.rn.HasReady(); r.startQueuedReads() {
		if err := r.handleReady(); err != nil {
			return err
		}
	}
	return nil
}

func (r *Replica) stepRaft(m *pb.RaftMessage) {
	r.nodes[m.From] = m.FromNode
	r.rn.Step(raftMessageFromProto(m))
}

// halt takes the replica out of service after a failure to persist Raft state.
// Continuing would mean voting, acknowledging or applying on the basis of state
// that is not on disk, which can lose committed writes for the whole group. A
// stopped replica only costs its group one member.
func (r *Replica) halt(err error) {
	log.Printf("%s: HALTED, no longer participating in Raft: %v", r, err)
	r.leading.Store(nil)
	r.leaderNode.Store(0)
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
		r.leading.Store(newLeadership(r.ctx, r.rn.Term(), r.store.Clock.Now()))
	case s.RaftState != raft.StateLeader:
		r.leading.Store(nil)
		if l != nil {
			l.end(ErrNotLeader)
		}
		r.failReads(ErrNotLeader)
	}
	r.leaderNode.Store(r.nodes[s.Lead])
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
	rd, err := r.rn.Ready()
	if err != nil {
		return err
	}
	if rd.SoftState != nil {
		r.updateLeadership(*rd.SoftState)
	}

	// All that has to be stored goes into one atomic write, so a crash cannot expose
	// anything in between, and the disk is waited for at most once.
	b := r.store.Engine.NewBatch()
	var done *application
	if rd.Snapshot.IsEmpty() {
		done, err = r.apply(b, rd.CommittedEntries)
	} else {
		// Nothing else has happened since it was received, so there are no entries.
		err = r.stageSnapshot(b, rd.Snapshot)
	}
	if err != nil {
		return err
	}
	if err := r.log.StageReady(b, rd); err != nil {
		return err
	}
	if len(rd.CommittedEntries) > 0 {
		if err := r.log.StageApplied(b, rd.CommittedEntries[len(rd.CommittedEntries)-1].Index); err != nil {
			return err
		}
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
	if !rd.Snapshot.IsEmpty() {
		r.finishSnapshot(rd.Snapshot)
	}
	if done != nil {
		if err := r.finishApply(done); err != nil {
			return err
		}
	}
	r.rn.Advance(rd)
	if !rd.Snapshot.IsEmpty() || done != nil && len(done.changes) > 0 {
		r.rn.SetMembers(raftMembers(r.Descriptor()))
		r.rn.Beat() // so that the others apply it, too, without delay
	}
	r.releaseReads(rd.ReadStates)
	for _, to := range rd.NeedSnapshot {
		if err := r.startSnapshot(to); err != nil {
			return err
		}
	}
	return r.trimLog()
}

// sendMessages sends those of msgs that precede the sync, or the others.
func (r *Replica) sendMessages(msgs []raft.Message, precedingSync bool) {
	out := make(map[int32][]raft.Message)
	for _, m := range msgs {
		if node := r.nodes[m.To]; node != 0 && m.PrecedesSync() == precedingSync {
			out[node] = append(out[node], m)
		}
	}
	for node, msgs := range out {
		r.store.send(node, r.rangeID, msgs)
	}
}

// trimLog discards old entries when there are enough newer ones. What is left are between
// LogRetention and twice as many bytes of applied entries, so that a member that was away
// for a moment can catch up without a snapshot.
func (r *Replica) trimLog() error {
	if r.retainedBytes < r.store.LogRetention {
		return nil
	}
	if to := min(r.retained, r.rn.CompactableIndex()); to >= r.log.FirstIndex() {
		b := r.store.Engine.NewBatch()
		if err := r.log.StageCompact(b, to); err != nil {
			return err
		}
		if err := b.CommitNoSync(); err != nil {
			return err
		}
	}
	r.retained, r.retainedBytes = r.rn.Applied(), 0
	return nil
}

// application is the outcome of applying committed entries.
type application struct {
	entries []raft.Entry
	resps   []*pb.BatchResponse // one for each entry that is a command
	changes []*pb.DescriptorChange
}

// apply works out what committed entries do to the state machine and adds it to b. Once
// that is committed, finishApply must be called.
//
// The returned error means that the entries could not be applied at all, while other
// replicas may have applied them. A command that is itself invalid is reported to
// the proposer instead, because every replica rejects it alike.
func (r *Replica) apply(b storage.Batch, entries []raft.Entry) (*application, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	out := &application{entries: entries, resps: make([]*pb.BatchResponse, len(entries))}
	desc := r.Descriptor()
	state := lsm.NewWriteBuffer(r.store.Engine)
	for i, entry := range entries {
		r.retainedBytes += len(entry.Data)
		if len(entry.Data) == 0 {
			continue // a new leader's first entry
		}
		r.written.Add(int64(len(entry.Data)))
		var cmd pb.Command
		if err := proto.Unmarshal(entry.Data, &cmd); err != nil {
			return nil, fmt.Errorf("decode command at index %d: %w", entry.Index, err)
		}
		group := state.NewBatch()
		if cmd.Change != nil {
			ok, err := r.stageChange(group, desc, cmd.Change)
			if err != nil {
				return nil, fmt.Errorf("change range at index %d: %w", entry.Index, err)
			}
			out.resps[i] = &pb.BatchResponse{}
			if ok {
				desc = cmd.Change.Range
				out.changes = append(out.changes, cmd.Change)
			} else {
				out.resps[i].Error = &pb.Error{Message: ErrRangeChanged.Error()}
			}
		} else {
			changes := lsm.NewWriteBuffer(state)
			resp, err := evaluate(changes, desc, &cmd)
			if err != nil {
				return nil, fmt.Errorf("execute command at index %d: %w", entry.Index, err)
			}
			out.resps[i] = resp
			if resp.Error == nil {
				changes.StageInto(group)
			}
		}
		if err := group.Commit(); err != nil {
			return nil, err
		}
	}
	state.StageInto(b)
	return out, nil
}

// finishApply makes known what apply has done.
func (r *Replica) finishApply(a *application) error {
	for _, c := range a.changes {
		r.learnNodes(c.Range)
		if c.SplitOff == nil {
			r.desc.Store(c.Range)
		} else if err := r.store.finishSplit(r, c.Range, c.SplitOff); err != nil {
			return err
		}
	}
	r.answer(a.entries, a.resps)
	return nil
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
