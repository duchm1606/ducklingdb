package kvserver

import (
	"bytes"
	"context"
	"fmt"
	"iter"
	"log"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/raft"
	"github.com/duchm1606/ducklingdb/internal/storage"
)

const (
	snapshotChunkBytes = 1 << 20
	snapshotTimeout    = 2 * time.Minute
	// snapshotDelay is how long to wait after a replica did not take a snapshot, or before the
	// first one for a new range. Most often it will need none, as it is just about to apply
	// the split.
	snapshotDelay = 500 * time.Millisecond
)

// sentSnapshot tells the loop what has become of a snapshot.
type sentSnapshot struct {
	msg raft.Message
	err error
}

// incomingSnapshot is a snapshot that has been received in full.
type incomingSnapshot struct {
	msg     *pb.RaftMessage
	desc    *pb.RangeDescriptor
	entries []*pb.EngineEntry
	done    chan error // gets the outcome
}

// startSnapshot begins to send the state of this replica to another. It does nothing if
// this is not a good time. Raft will ask again.
func (r *Replica) startSnapshot(to uint64) error {
	if time.Now().Before(r.noSnapshotTill[to]) {
		return nil
	}
	select {
	case r.store.snapshots <- struct{}{}:
	default:
		return nil // enough others are under way
	}
	release := func() { <-r.store.snapshots }
	m, ok := r.rn.StartSnapshot(to)
	if !ok {
		release()
		return nil
	}
	// The iterator sees the state as it is now, whatever happens later.
	it, err := r.store.Engine.NewIterator()
	if err != nil {
		release()
		return err
	}
	desc, node := r.Descriptor(), r.nodes[to]
	msg := raftMessageToProto(m)
	msg.RangeId, msg.FromNode, msg.Clock = r.rangeID, r.store.NodeID, pb.FromHLC(r.store.Clock.Now())
	r.stopped.Go(func() {
		defer release()
		defer it.Close()
		ctx, cancel := context.WithTimeout(r.ctx, snapshotTimeout)
		defer cancel()
		sent := sentSnapshot{msg: m, err: r.store.Transport.SendSnapshot(ctx, node, snapshotChunks(msg, desc, it))}
		select {
		case r.sentc <- sent:
		case <-r.ctx.Done():
		}
	})
	return nil
}

func (r *Replica) snapshotSent(s sentSnapshot) {
	if s.err != nil {
		log.Printf("%s: snapshot for node %d failed: %v", r, r.nodes[s.msg.To], s.err)
		r.noSnapshotTill[s.msg.To] = time.Now().Add(snapshotDelay)
	}
	r.rn.SnapshotSent(s.msg, s.err == nil)
}

// snapshotChunks yields all that the engine has for the keys of a range.
func snapshotChunks(msg *pb.RaftMessage, desc *pb.RangeDescriptor, it storage.Iterator) iter.Seq2[*pb.SnapshotChunk, error] {
	return func(yield func(*pb.SnapshotChunk, error) bool) {
		if !yield(&pb.SnapshotChunk{Message: msg, Range: desc}, nil) {
			return
		}
		chunk, size := &pb.SnapshotChunk{}, 0
		for key, value := range engineEntries(it, desc.Span()) {
			chunk.Entries = append(chunk.Entries, &pb.EngineEntry{Key: bytes.Clone(key), Value: bytes.Clone(value)})
			if size += len(key) + len(value); size >= snapshotChunkBytes {
				if !yield(chunk, nil) {
					return
				}
				chunk, size = &pb.SnapshotChunk{}, 0
			}
		}
		if size > 0 {
			yield(chunk, nil)
		}
	}
}

// engineEntries yields the pairs of the engine that make up the state of a range with
// these keys.
func engineEntries(it storage.Iterator, span keys.Span) iter.Seq2[[]byte, []byte] {
	return func(yield func(key, value []byte) bool) {
		for _, part := range span.Engine() {
			for ok := it.Seek(part.Start); ok && part.Contains(it.Key()); ok = it.Next() {
				if !yield(it.Key(), it.Value()) {
					return
				}
			}
		}
	}
}

// offerSnapshot hands a snapshot to the loop of an existing replica.
func (r *Replica) offerSnapshot(ctx context.Context, in *incomingSnapshot) error {
	select {
	case r.snapshotc <- in:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-r.ctx.Done():
		return errStopped
	}
}

// receiveSnapshot has Raft decide about a snapshot. If it is wanted, it gets installed.
func (r *Replica) receiveSnapshot(in *incomingSnapshot) error {
	r.nodes[in.msg.From] = in.msg.FromNode
	r.incoming = in
	r.rn.Step(raftMessageFromProto(in.msg))
	err := r.handleReady()
	r.incoming = nil
	in.done <- err
	return err
}

// stageSnapshot replaces the state machine by the incoming snapshot.
func (r *Replica) stageSnapshot(b storage.Batch, at raft.SnapshotMetadata) error {
	it, err := r.store.Engine.NewIterator()
	if err != nil {
		return err
	}
	defer it.Close()
	// Never does a range gain keys. So nothing else can be in the way.
	for key := range engineEntries(it, r.Descriptor().Span()) {
		b.Delete(key)
	}
	size := 0
	for _, e := range r.incoming.entries {
		b.Put(e.Key, e.Value)
		size += len(e.Key) + len(e.Value)
	}
	log.Printf("%s: installs a snapshot at index %d (%d bytes)", r, at.Index, size)
	return stageReplica(b, r.incoming.desc, r.store.NodeID)
}

// finishSnapshot is called once the snapshot is on disk.
func (r *Replica) finishSnapshot(at raft.SnapshotMetadata) {
	r.desc.Store(r.incoming.desc)
	r.learnNodes(r.incoming.desc)
	// The snapshot skips over individual entries, so whether a command we proposed at one
	// of these indexes was committed can no longer be known.
	for index, p := range r.pending {
		if index <= at.Index {
			p.done(nil, ErrAmbiguous)
			delete(r.pending, index)
		}
	}
}

func (r *Replica) String() string { return fmt.Sprintf("node %d range %d", r.store.NodeID, r.rangeID) }
