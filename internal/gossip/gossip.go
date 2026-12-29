package gossip

import (
	"context"
	"io"
	"strings"
	"sync"
	"time"

	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/rpc"
	"github.com/duchm1606/ducklingdb/internal/util/stop"
)

// exchangeTimeout bounds one exchange with a peer.
const exchangeTimeout = time.Second

type Gossip struct {
	pb.UnimplementedGossipServiceServer

	nodeID int32
	addr   string
	store  *InfoStore

	mu        sync.RWMutex
	peers     map[string]struct{}
	callbacks map[string][]func(key string, val []byte) // keyPrefix → listeners

	rpcCtx  *rpc.Context
	stopper *stop.Stopper

	interval time.Duration
}

// New returns the gossip of the node that others reach at addr. After Start, it exchanges
// news with all its peers once per interval.
func New(nodeID int32, addr string, rpcCtx *rpc.Context, stopper *stop.Stopper, interval time.Duration) *Gossip {
	return &Gossip{
		nodeID:    nodeID,
		addr:      addr,
		store:     NewInfoStore(),
		peers:     make(map[string]struct{}),
		callbacks: make(map[string][]func(string, []byte)),
		rpcCtx:    rpcCtx,
		stopper:   stopper,
		interval:  interval,
	}
}

// RegisterCallback registers fn to be called whenever gossip info whose key
// starts with keyPrefix is received or updated. fn is called with the full
// key and the raw value bytes.
func (g *Gossip) RegisterCallback(keyPrefix string, fn func(key string, val []byte)) {
	g.mu.Lock()
	g.callbacks[keyPrefix] = append(g.callbacks[keyPrefix], fn)
	g.mu.Unlock()
}

// receive takes over what a peer has sent, and tells those who have registered for what is
// new to this node.
func (g *Gossip) receive(delta map[string]*pb.Info) {
	for _, p := range delta {
		info := protoToInfo(p)
		if !g.store.Combine(info) {
			continue
		}
		var interested []func(key string, val []byte)
		g.mu.RLock()
		for prefix, fns := range g.callbacks {
			if strings.HasPrefix(info.Key, prefix) {
				interested = append(interested, fns...)
			}
		}
		g.mu.RUnlock()
		for _, fn := range interested {
			fn(info.Key, info.Value) // without the lock, so that it can use g
		}
	}
}

func (g *Gossip) AddInfo(key string, val []byte, ttl time.Duration) {
	g.store.AddInfo(key, val, ttl, g.nodeID)
}

func (g *Gossip) GetInfo(key string) (*Info, bool) {
	return g.store.GetInfo(key)
}

// Peers returns a snapshot of the current peer address set.
func (g *Gossip) Peers() []string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := make([]string, 0, len(g.peers))
	for addr := range g.peers {
		out = append(out, addr)
	}
	return out
}

func (g *Gossip) AddPeer(addr string) {
	if addr == "" || addr == g.addr {
		return
	}
	g.mu.Lock()
	g.peers[addr] = struct{}{}
	g.mu.Unlock()
}

func (g *Gossip) Start() {
	g.stopper.RunWorker(func() {
		ticker := time.NewTicker(g.interval)
		defer ticker.Stop()
		for {
			g.gossipRound()
			select {
			case <-g.stopper.ShouldStop():
				return
			case <-ticker.C:
			}
		}
	})
}

// gossipRound talks to all peers at the same time, so that those who do not answer do not
// hold up the news for the others.
func (g *Gossip) gossipRound() {
	var exchanges sync.WaitGroup
	for _, addr := range g.Peers() {
		exchanges.Go(func() { _ = g.gossipWithPeer(addr) })
	}
	exchanges.Wait()
}

// Gossip implements GossipServiceServer. The client opens a stream,
// sends its delta + high-water, and we respond with our own delta.
// The stream stays open for repeated exchanges.
func (g *Gossip) Gossip(stream pb.GossipService_GossipServer) error {
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}

		g.receive(msg.Delta)

		// Learn about this peer for future rounds.
		g.AddPeer(msg.Addr)

		// Compute what they haven't seen yet and reply.
		delta := g.store.Delta(int32MapCopy(msg.HighWater))
		resp := &pb.GossipMessage{
			NodeId:    g.nodeID,
			Addr:      g.addr,
			Delta:     infosToProto(delta),
			HighWater: g.store.HighWater(),
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
}

// GossipWithPeerForTest triggers a single gossip round with addr and is
// exported for use in tests outside this package.
func (g *Gossip) GossipWithPeerForTest(addr string) error {
	return g.gossipWithPeer(addr)
}

// gossipWithPeer is the client side: dial peer, exchange one round.
func (g *Gossip) gossipWithPeer(addr string) error {
	conn, err := g.rpcCtx.GRPCDialNode(addr)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), exchangeTimeout)
	defer cancel()
	stream, err := pb.NewGossipServiceClient(conn).Gossip(ctx)
	if err != nil {
		return err
	}

	msg := &pb.GossipMessage{
		NodeId:    g.nodeID,
		Addr:      g.addr,
		Delta:     infosToProto(g.store.AllInfos()),
		HighWater: g.store.HighWater(),
	}
	if err := stream.Send(msg); err != nil {
		return err
	}
	if err := stream.CloseSend(); err != nil {
		return err
	}

	resp, err := stream.Recv()
	if err != nil && err != io.EOF {
		return err
	}
	if resp != nil {
		g.receive(resp.Delta)
		g.AddPeer(resp.Addr)
	}
	return nil
}

// --- converters between gossip.Info and pb.Info ---

func protoToInfo(p *pb.Info) *Info {
	var ttl time.Duration
	if p.TtlSeconds > 0 {
		ttl = time.Duration(p.TtlSeconds) * time.Second
	}
	return &Info{
		Key:       p.Key,
		Value:     p.Value,
		OrigStamp: p.OrigStamp,
		NodeID:    p.NodeId,
		TTL:       ttl,
		CreatedAt: time.Now(),
	}
}

func infoToProto(i *Info) *pb.Info {
	return &pb.Info{
		Key:        i.Key,
		Value:      i.Value,
		OrigStamp:  i.OrigStamp,
		NodeId:     i.NodeID,
		TtlSeconds: int64((i.TTL + time.Second - 1) / time.Second), // 0 would mean forever
	}
}

func infosToProto(infos map[string]*Info) map[string]*pb.Info {
	out := make(map[string]*pb.Info, len(infos))
	for k, v := range infos {
		out[k] = infoToProto(v)
	}
	return out
}

// int32MapCopy converts proto's map[int32]int64 to a plain Go map.
func int32MapCopy(m map[int32]int64) map[int32]int64 {
	out := make(map[int32]int64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
