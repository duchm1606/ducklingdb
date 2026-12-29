package server

import (
	"context"
	"errors"
	"io"
	"iter"
	"log"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/duchm1606/ducklingdb/internal/kv/kvserver"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
)

const (
	raftSendQueue   = 1024
	raftSendTimeout = 500 * time.Millisecond
	// raftBatchBytes ends a batch of messages. It is far below rpc.MaxMessageBytes, as the
	// last message of a batch can be of any size.
	raftBatchBytes = 4 << 20
)

// raftTransport delivers outbound Raft messages over gRPC.
//
// Each node has one worker and a bounded queue, so an unreachable node costs a
// fixed amount of memory and never delays messages to the others. Messages that
// do not fit are dropped, which Raft is built to tolerate: the leader resends
// whatever a follower has not acknowledged. While one call is under way, messages of all
// ranges pile up, and go into the next one together.
type raftTransport struct {
	addresses *addressBook
	stopper   *Stopper

	mu     sync.Mutex
	queues map[int32]chan *pb.RaftMessage
}

func newRaftTransport(addresses *addressBook, stopper *Stopper) *raftTransport {
	return &raftTransport{addresses: addresses, stopper: stopper, queues: make(map[int32]chan *pb.RaftMessage)}
}

// Send implements kvserver.Transport.
func (t *raftTransport) Send(node int32, msgs []*pb.RaftMessage) {
	queue := t.queue(node)
	for _, m := range msgs {
		select {
		case queue <- m:
		default:
		}
	}
}

func (t *raftTransport) queue(node int32) chan *pb.RaftMessage {
	t.mu.Lock()
	defer t.mu.Unlock()
	queue, ok := t.queues[node]
	if !ok {
		queue = make(chan *pb.RaftMessage, raftSendQueue)
		t.queues[node] = queue
		t.stopper.RunWorker(func() { t.deliver(node, queue) })
	}
	return queue
}

func (t *raftTransport) deliver(to int32, queue <-chan *pb.RaftMessage) {
	ctx := t.stopper.Context() // lest shutdown waits for a slow peer
	reachable := true
	for {
		var batch pb.RaftMessageBatch
		select {
		case <-ctx.Done():
			return
		case m := <-queue:
			batch.Messages = append(batch.Messages, m)
		}
		for size := 0; len(queue) > 0 && size < raftBatchBytes; {
			m := <-queue
			batch.Messages = append(batch.Messages, m)
			size += proto.Size(m)
		}
		err := t.step(ctx, to, &batch)
		// Log changes, not every failure: a dead peer fails 30 times a second.
		if ok := err == nil; ok != reachable && ctx.Err() == nil {
			reachable = ok
			if ok {
				log.Printf("[raft] node %d is reachable again", to)
			} else {
				log.Printf("[raft] cannot reach node %d (will keep retrying): %v", to, err)
			}
		}
	}
}

func (t *raftTransport) step(ctx context.Context, to int32, batch *pb.RaftMessageBatch) error {
	conn, err := t.addresses.dial(to)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, raftSendTimeout)
	defer cancel()
	_, err = pb.NewRaftServiceClient(conn).Step(ctx, batch)
	return err
}

// SendSnapshot implements kvserver.Transport.
func (t *raftTransport) SendSnapshot(ctx context.Context, to int32, chunks iter.Seq2[*pb.SnapshotChunk, error]) error {
	conn, err := t.addresses.dial(to)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := pb.NewRaftServiceClient(conn).InstallSnapshot(ctx)
	if err != nil {
		return err
	}
	for chunk, err := range chunks {
		if err != nil {
			return err
		}
		if err := stream.Send(chunk); err != nil {
			break // the receiver has closed the stream, and says why
		}
	}
	_, err = stream.CloseAndRecv()
	return err
}

// raftService receives what raftTransport sends.
type raftService struct {
	pb.UnimplementedRaftServiceServer
	store *kvserver.Store
}

func (s *raftService) Step(_ context.Context, batch *pb.RaftMessageBatch) (*pb.RaftMessageResponse, error) {
	s.store.HandleRaftMessages(batch.Messages)
	return &pb.RaftMessageResponse{}, nil
}

func (s *raftService) InstallSnapshot(stream pb.RaftService_InstallSnapshotServer) error {
	err := s.store.InstallSnapshot(stream.Context(), func(yield func(*pb.SnapshotChunk, error) bool) {
		for {
			chunk, err := stream.Recv()
			if errors.Is(err, io.EOF) || !yield(chunk, err) || err != nil {
				return
			}
		}
	})
	if err != nil {
		return err
	}
	return stream.SendAndClose(&pb.SnapshotResponse{})
}
