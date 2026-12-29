package server

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/raft"
	"github.com/duchm1606/ducklingdb/internal/rpc"
)

const (
	raftSendQueue       = 256
	raftSendTimeout     = 500 * time.Millisecond
	raftSnapshotTimeout = 30 * time.Second
)

var errUnknownPeer = errors.New("address not known from gossip yet")

// raftTransport delivers outbound Raft messages over gRPC.
//
// Each peer has one worker and a bounded queue, so an unreachable peer costs a
// fixed amount of memory and never delays messages to the others. Messages that
// do not fit are dropped, which Raft is built to tolerate: the leader resends
// whatever a follower has not acknowledged.
//
// Snapshots travel outside the queue. One can take far longer to send than an
// election timeout, and heartbeats stuck behind it would cost the leader its
// quorum. At most one per peer is in flight; the leader offers another if the
// follower still needs it.
type raftTransport struct {
	self    uint64
	resolve func(nodeID uint64) string
	rpcCtx  *rpc.Context
	stopper *Stopper

	mu    sync.Mutex
	peers map[uint64]*raftPeer
}

type raftPeer struct {
	id       uint64
	queue    chan raft.Message
	snapshot chan raft.Message
}

func newRaftTransport(self uint64, resolve func(uint64) string, rpcCtx *rpc.Context, stopper *Stopper) *raftTransport {
	return &raftTransport{
		self: self, resolve: resolve, rpcCtx: rpcCtx, stopper: stopper,
		peers: make(map[uint64]*raftPeer),
	}
}

// send queues msgs for delivery. It never blocks.
func (t *raftTransport) send(msgs []raft.Message) {
	for _, m := range msgs {
		p := t.peer(m.To)
		c := p.queue
		if m.Type == raft.MsgSnap {
			c = p.snapshot
		}
		select {
		case c <- m:
		default:
		}
	}
}

func (t *raftTransport) peer(id uint64) *raftPeer {
	t.mu.Lock()
	defer t.mu.Unlock()
	p, ok := t.peers[id]
	if !ok {
		p = &raftPeer{
			id:       id,
			queue:    make(chan raft.Message, raftSendQueue),
			snapshot: make(chan raft.Message),
		}
		t.peers[id] = p
		t.stopper.RunWorker(func() { t.deliver(p.id, p.queue, raftSendTimeout) })
		t.stopper.RunWorker(func() { t.deliver(p.id, p.snapshot, raftSnapshotTimeout) })
	}
	return p
}

func (t *raftTransport) deliver(to uint64, c <-chan raft.Message, timeout time.Duration) {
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
		select {
		case <-ctx.Done():
			return
		case m := <-c:
			err := t.step(ctx, m, timeout)
			// Log changes, not every failure: a dead peer fails 30 times a second.
			if ok := err == nil; ok != reachable && ctx.Err() == nil {
				reachable = ok
				if ok {
					log.Printf("[raft] node %d: node %d is reachable again", t.self, to)
				} else {
					log.Printf("[raft] node %d: cannot reach node %d (will keep retrying): %v", t.self, to, err)
				}
			}
		}
	}
}

func (t *raftTransport) step(ctx context.Context, m raft.Message, timeout time.Duration) error {
	addr := t.resolve(m.To)
	if addr == "" {
		return errUnknownPeer
	}
	conn, err := t.rpcCtx.GRPCDialNode(addr)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	_, err = pb.NewRaftServiceClient(conn).Step(ctx, raftMessageToProto(m))
	return err
}
