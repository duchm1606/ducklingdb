package server

import (
	"context"
	"errors"
	"io"
	"iter"
	"log"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/duchm1606/ducklingdb/internal/kv/kvserver"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/rpc"
)

const (
	raftSendQueue   = 1024
	raftSendTimeout = 500 * time.Millisecond
	// raftBatchBytes ends a batch of messages. It is far below rpc.MaxMessageBytes, as the
	// last message of a batch can be of any size.
	raftBatchBytes = 4 << 20
)

var errUnknownNode = errors.New("its address is not known yet")

// raftTransport delivers outbound Raft messages over gRPC.
//
// Each node has one worker and a bounded queue, so an unreachable node costs a
// fixed amount of memory and never delays messages to the others. Messages that
// do not fit are dropped, which Raft is built to tolerate: the leader resends
// whatever a follower has not acknowledged. While one call is under way, messages of all
// ranges pile up, and go into the next one together.
type raftTransport struct {
	conns   *nodeConns
	stopper *Stopper

	mu     sync.Mutex
	queues map[int32]chan *pb.RaftMessage
}

func newRaftTransport(conns *nodeConns, stopper *Stopper) *raftTransport {
	return &raftTransport{conns: conns, stopper: stopper, queues: make(map[int32]chan *pb.RaftMessage)}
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
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-t.stopper.ShouldStop():
			cancel() // do not make shutdown wait for a slow peer
		case <-ctx.Done():
		}
	}()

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
	conn, err := t.conns.dial(to)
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
	conn, err := t.conns.dial(to)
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

// nodeConns connects to nodes by their ID. It learns the addresses from gossip.
type nodeConns struct {
	rpcCtx *rpc.Context

	mu    sync.RWMutex
	addrs map[int32]string
}

func (c *nodeConns) learn(desc *pb.NodeDescriptor) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.addrs[desc.NodeId] = desc.Address
}

// nodeAt returns the ID of the node with the given address, or 0 if it is not known.
func (c *nodeConns) nodeAt(addr string) int32 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for id, a := range c.addrs {
		if a == addr {
			return id
		}
	}
	return 0
}

func (c *nodeConns) dial(node int32) (*grpc.ClientConn, error) {
	c.mu.RLock()
	addr := c.addrs[node]
	c.mu.RUnlock()
	if addr == "" {
		return nil, errUnknownNode
	}
	return c.rpcCtx.GRPCDialNode(addr)
}
