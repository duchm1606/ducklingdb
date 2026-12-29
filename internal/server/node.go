package server

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/duchm1606/ducklingdb/internal/gossip"
	"github.com/duchm1606/ducklingdb/internal/kv/kvserver"
	"github.com/duchm1606/ducklingdb/internal/kv/kvserver/liveness"
	"github.com/duchm1606/ducklingdb/internal/kv/placement"
	"github.com/duchm1606/ducklingdb/internal/kv/router"
	"github.com/duchm1606/ducklingdb/internal/kv/txncoord"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/rpc"
	"github.com/duchm1606/ducklingdb/internal/sql/pgwire"
	"github.com/duchm1606/ducklingdb/internal/storage"
	"github.com/duchm1606/ducklingdb/internal/storage/lsm"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
)

const (
	defaultHeartbeatWorkerInterval = 1 * time.Second
	defaultPeerResolveTimeout      = 10 * time.Second
)

type NodeID int32

type NodeConfig struct {
	Addr              string // for other nodes
	SQLAddr           string // for PostgreSQL clients; "" → they are not served
	DataDir           string
	JoinAddrs         []string
	Peers             []string
	MaxOffset         time.Duration
	NodeID            NodeID
	LivenessThreshold time.Duration // 0 → default (5s)
	HeartbeatInterval time.Duration // 0 → default (1s)
	MaxRangeBytes     int64         // a larger range is split; 0 → default (64 MiB)
}

type Node struct {
	id           NodeID
	clusterID    ClusterID
	desc         *pb.NodeDescriptor
	engine       storage.Engine
	clock        *hlc.Clock
	rpcServer    *rpc.Server
	rpcContext   *rpc.Context
	gossip       *gossip.Gossip
	liveness     *liveness.NodeLiveness
	clockMonitor *rpc.RemoteClockMonitor
	stopper      *Stopper
	conns        *nodeConns
	store        *kvserver.Store
	router       *router.Router
	db           *txncoord.DB
	placement    *placement.Manager
	firstRange   atomic.Pointer[pb.RangeDescriptor] // the newest one heard of
	sqlListener  net.Listener                       // nil if there is no SQLAddr
	sqlServer    *pgwire.Server

	heartbeatInterval time.Duration

	peerAddrs []string

	// peerResolveTimeout bounds one attempt at resolving peer NodeIDs from
	// gossip. Overridable in tests so the retry loop can be exercised quickly.
	peerResolveTimeout time.Duration
}

func NewNode(cfg NodeConfig) (*Node, error) {
	if cfg.MaxOffset == 0 {
		cfg.MaxOffset = 500 * time.Millisecond
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = defaultHeartbeatWorkerInterval
	}

	engine, err := lsm.OpenLSM(lsm.LSMOptions{Dir: cfg.DataDir})
	if err != nil {
		return nil, fmt.Errorf("open engine: %w", err)
	}

	clock := hlc.NewClock(hlc.SystemWallClock(), cfg.MaxOffset)

	srv, err := rpc.NewServer(cfg.Addr)
	if err != nil {
		engine.Close()
		return nil, fmt.Errorf("create rpc server: %w", err)
	}

	var sqlListener net.Listener
	if cfg.SQLAddr != "" {
		if sqlListener, err = net.Listen("tcp", cfg.SQLAddr); err != nil {
			srv.Stop()
			engine.Close()
			return nil, fmt.Errorf("listen for SQL clients: %w", err)
		}
	}

	rpcCtx := rpc.NewContext()

	var nodeID NodeID
	var clusterID ClusterID
	if cfg.NodeID != 0 {
		nodeID = cfg.NodeID
	} else {
		state, err := InitNode(engine, rpcCtx, cfg.JoinAddrs)
		if err != nil {
			if sqlListener != nil {
				sqlListener.Close()
			}
			srv.Stop()
			engine.Close()
			return nil, fmt.Errorf("init node: %w", err)
		}
		nodeID = state.NodeID
		clusterID = state.ClusterID
	}

	nodeAddr := normalizeAddr(cfg.Addr)
	desc := &pb.NodeDescriptor{
		NodeId:  int32(nodeID),
		Address: nodeAddr,
	}

	stopper := NewStopper()

	g := gossip.New(int32(nodeID), srv.Addr(), rpcCtx, stopper)
	for _, seed := range cfg.JoinAddrs {
		g.AddPeer(seed)
	}
	// Gossip with every group member, not just the seed: if the seed were the
	// only link, losing it would leave the others unable to find each other.
	for _, peer := range cfg.Peers {
		g.AddPeer(peer)
	}

	clockMonitor := rpc.NewRemoteClockMonitor(cfg.MaxOffset)

	nl := liveness.New(int32(nodeID), engine, clock, g, stopper)
	if cfg.LivenessThreshold > 0 {
		nl.SetThreshold(cfg.LivenessThreshold)
	}

	n := &Node{
		id:                 nodeID,
		clusterID:          clusterID,
		desc:               desc,
		engine:             engine,
		clock:              clock,
		rpcServer:          srv,
		rpcContext:         rpcCtx,
		gossip:             g,
		liveness:           nl,
		clockMonitor:       clockMonitor,
		stopper:            stopper,
		conns:              &nodeConns{rpcCtx: rpcCtx, addrs: map[int32]string{int32(nodeID): nodeAddr}},
		heartbeatInterval:  cfg.HeartbeatInterval,
		peerAddrs:          cfg.Peers,
		peerResolveTimeout: defaultPeerResolveTimeout,
		sqlListener:        sqlListener,
	}
	n.router = router.New(n)
	n.store = kvserver.NewStore(kvserver.StoreConfig{
		NodeID:    int32(nodeID),
		Engine:    engine,
		Clock:     clock,
		Transport: newRaftTransport(n.conns, stopper),
		Sender:    n.router,
	})
	n.db = txncoord.NewDB(n.router, clock)
	n.placement = placement.New(placement.Config{
		Store:         n.store,
		DB:            n.db,
		AnnounceFirst: n.announceFirstRange,
		MaxRangeBytes: cfg.MaxRangeBytes,
	})

	g.RegisterCallback(gossip.KeyNodeDescPrefix, func(key string, val []byte) {
		var nd pb.NodeDescriptor
		if err := proto.Unmarshal(val, &nd); err == nil {
			n.conns.learn(&nd)
		}
	})
	g.RegisterCallback(gossip.KeyFirstRange, func(key string, val []byte) {
		desc := &pb.RangeDescriptor{}
		if err := proto.Unmarshal(val, desc); err == nil {
			n.learnFirstRange(desc)
		}
	})

	allocator := newNodeIDAllocator(engine, clusterID)
	svc := &nodeServer{
		heartbeat: rpc.NewHeartbeatService(clock, int32(nodeID)),
		allocator: allocator,
		clusterID: clusterID,
		node:      n,
	}
	pb.RegisterInternalServer(srv.GRPCServer(), svc)
	pb.RegisterGossipServiceServer(srv.GRPCServer(), g)

	pb.RegisterRaftServiceServer(srv.GRPCServer(), &raftService{store: n.store})

	return n, nil
}

func (n *Node) Start() {
	n.rpcServer.Start()
	n.gossip.Start()
	n.liveness.Start()
	n.startHeartbeatWorker()

	// Gossip own descriptor so peers can resolve our NodeID.
	descBytes, _ := proto.Marshal(n.desc)
	n.gossip.AddInfo(gossip.MakeNodeDescKey(int32(n.id)), descBytes, 0)

	n.stopper.RunWorker(func() {
		if err := n.startStore(); err != nil {
			log.Printf("node %d: no data is served: %v", n.id, err)
			return
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			select {
			case <-n.stopper.ShouldStop():
				cancel()
			case <-ctx.Done():
			}
		}()
		n.placement.Run(ctx)
	})
	if n.sqlListener != nil {
		n.sqlServer = pgwire.Serve(n.sqlListener, n.db)
	}
}

// startStore brings up this node's replicas. If it has none, it founds the cluster
// together with its peers first. A node without peers is a cluster of one.
func (n *Node) startStore() error {
	ranges, err := kvserver.StoredRanges(n.engine)
	if err != nil {
		return err
	}
	if len(ranges) > 0 && len(n.peerAddrs) > 0 {
		// Before we went down we may have helped a leader serve a read at a timestamp our
		// clock has not reached yet. Taking part in elections before then could give a range
		// a leader that writes below that read.
		select {
		case <-time.After(n.clock.MaxOffset()):
		case <-n.stopper.ShouldStop():
			return nil
		}
	}
	if len(ranges) == 0 {
		nodes := []int32{int32(n.id)}
		if len(n.peerAddrs) > 0 {
			if nodes = n.waitForPeers(); nodes == nil {
				return nil
			}
		}
		if err := kvserver.Bootstrap(n.engine, nodes); err != nil {
			return err
		}
	}
	return n.store.Start()
}

// WaitForLeader blocks until this node's Raft group has a leader, or the
// timeout expires. Writes are rejected until then, so tests and clients that
// write immediately after Start need this.
func (n *Node) WaitForLeader(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if r := n.store.Replica(1); r != nil && r.LeaderNode() != 0 {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

// waitForPeers returns the IDs of all founding members, in order, once each has made
// itself known, or nil if the node is stopped before.
func (n *Node) waitForPeers() []int32 {
	for {
		var ids []int32
		for _, addr := range n.peerAddrs {
			if id := n.conns.nodeAt(addr); id != 0 {
				ids = append(ids, id)
			}
		}
		if len(ids) == len(n.peerAddrs) {
			slices.Sort(ids)
			return ids
		}
		select {
		case <-time.After(100 * time.Millisecond):
		case <-n.stopper.ShouldStop():
			return nil
		}
	}
}

// Self implements router.Nodes.
func (n *Node) Self() int32 { return int32(n.id) }

// Send implements router.Nodes.
func (n *Node) Send(ctx context.Context, node int32, req *pb.BatchRequest) (*pb.BatchResponse, error) {
	if node == int32(n.id) {
		return n.store.Send(ctx, req)
	}
	conn, err := n.conns.dial(node)
	if err != nil {
		return nil, err
	}
	return pb.NewInternalClient(conn).Batch(ctx, req)
}

// FirstRange implements router.Nodes.
func (n *Node) FirstRange() *pb.RangeDescriptor {
	if r := n.store.Replica(1); r != nil {
		n.learnFirstRange(r.Descriptor())
	}
	return n.firstRange.Load()
}

func (n *Node) learnFirstRange(desc *pb.RangeDescriptor) {
	for {
		old := n.firstRange.Load()
		if old != nil && old.Generation >= desc.Generation || n.firstRange.CompareAndSwap(old, desc) {
			return
		}
	}
}

// announceFirstRange gossips desc unless others already know.
func (n *Node) announceFirstRange(desc *pb.RangeDescriptor) {
	if info, ok := n.gossip.GetInfo(gossip.KeyFirstRange); ok {
		var known pb.RangeDescriptor
		if err := proto.Unmarshal(info.Value, &known); err == nil && known.Generation >= desc.Generation {
			return
		}
	}
	if data, err := proto.Marshal(desc); err == nil {
		n.gossip.AddInfo(gossip.KeyFirstRange, data, 0)
	}
}

// startHeartbeatWorker periodically pings all gossip peers, measures clock
// offsets, and updates the RemoteClockMonitor. It logs (but does not crash)
// when an offset exceeds maxOffset.
func (n *Node) startHeartbeatWorker() {
	n.stopper.RunWorker(func() {
		ticker := time.NewTicker(n.heartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-n.stopper.ShouldStop():
				return
			case <-ticker.C:
				n.measurePeerOffsets()
			}
		}
	})
}

func (n *Node) measurePeerOffsets() {
	for _, addr := range n.gossip.Peers() {
		conn, err := n.rpcContext.GRPCDialNode(addr)
		if err != nil {
			continue
		}
		client := pb.NewInternalClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		remoteID, offset, err := rpc.MeasureOffsetFromClient(ctx, client, n.clock, int32(n.id))
		cancel()
		if err != nil {
			continue
		}
		n.clockMonitor.UpdateOffset(remoteID, offset)
	}
}

func (n *Node) Stop() {
	if n.sqlServer != nil {
		n.sqlServer.Close()
	} else if n.sqlListener != nil {
		n.sqlListener.Close()
	}
	n.db.Close()
	// Order matters. Background workers go first, because one of them starts the store.
	// Then the store, which writes to the engine, and the engine last.
	n.stopper.Stop()
	n.store.Stop()
	n.rpcServer.Stop()
	n.rpcContext.Close()
	n.engine.Close()
}

// normalizeAddr converts ":port" to "127.0.0.1:port" to match the peer
// address format used by the --peers CLI flag.
func normalizeAddr(addr string) string {
	if strings.HasPrefix(addr, ":") {
		return "127.0.0.1" + addr
	}
	return addr
}

func (n *Node) NodeID() NodeID       { return n.id }
func (n *Node) ClusterID() ClusterID { return n.clusterID }

func (n *Node) Descriptor() *pb.NodeDescriptor { return n.desc }
func (n *Node) Engine() storage.Engine         { return n.engine }
func (n *Node) Clock() *hlc.Clock              { return n.clock }
func (n *Node) RPCAddr() string                { return n.rpcServer.Addr() }

// SQLAddr returns the address that PostgreSQL clients can connect to.
func (n *Node) SQLAddr() string                       { return n.sqlListener.Addr().String() }
func (n *Node) RPCContext() *rpc.Context              { return n.rpcContext }
func (n *Node) Gossip() *gossip.Gossip                { return n.gossip }
func (n *Node) Liveness() *liveness.NodeLiveness      { return n.liveness }
func (n *Node) ClockMonitor() *rpc.RemoteClockMonitor { return n.clockMonitor }
func (n *Node) Stopper() *Stopper                     { return n.stopper }

// DB runs transactions with this node as their coordinator.
func (n *Node) DB() *txncoord.DB { return n.db }

// Store holds the node's replicas.
func (n *Node) Store() *kvserver.Store { return n.store }

type nodeServer struct {
	pb.UnimplementedInternalServer
	heartbeat *rpc.HeartbeatService
	allocator *NodeIDAllocator
	clusterID ClusterID
	node      *Node
}

func (s *nodeServer) Heartbeat(ctx context.Context, req *pb.PingRequest) (*pb.PingResponse, error) {
	return s.heartbeat.Heartbeat(ctx, req)
}

// unavailable reports that a request got no answer although nothing was wrong with
// it, using the code that tells clients so.
func unavailable(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	return status.Error(codes.Unavailable, err.Error())
}

// Batch serves the KV API. A batch that does not say for which range it is comes from a
// client that wants this node to take care of it.
func (s *nodeServer) Batch(ctx context.Context, req *pb.BatchRequest) (*pb.BatchResponse, error) {
	send := s.node.store.Send
	if req.Header.GetRangeId() == 0 {
		send = s.node.router.Batch
	}
	resp, err := send(ctx, req)
	if err != nil {
		return nil, unavailable(err)
	}
	return resp, nil
}

func (s *nodeServer) AllocateNodeID(_ context.Context, _ *pb.AllocateNodeIDRequest) (*pb.AllocateNodeIDResponse, error) {
	id, err := s.allocator.Allocate()
	if err != nil {
		return nil, err
	}
	return &pb.AllocateNodeIDResponse{
		NodeId:    int32(id),
		ClusterId: s.clusterID[:],
	}, nil
}
