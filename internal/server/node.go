// Package server puts the layers together into a node: the storage engine, the replicas in
// it, the connections to other nodes, and the service for SQL clients.
package server

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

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

type NodeID int32

// ClusterID tells clusters apart. It is random.
type ClusterID [16]byte

type NodeConfig struct {
	Addr    string // for other nodes, and where they are told to find this one
	SQLAddr string // for PostgreSQL clients; "" → they are not served
	DataDir string
	// JoinAddrs has the addresses of some nodes of the cluster that this one is or wants to
	// be a member of. A node that starts for the first time without any founds a cluster.
	JoinAddrs   []string
	JoinTimeout time.Duration // how long to wait for one of them; 0 → default (30s)

	MaxOffset time.Duration // what the clocks of the nodes may differ by; 0 → default (500ms)
	// HeartbeatInterval is how often nodes tell each other the news, among them that they
	// are alive. 0 → default (1s)
	HeartbeatInterval time.Duration
	DeadAfter         time.Duration // when to replace the replicas on a silent node; 0 → default (30s)
	MaxRangeBytes     int64         // a larger range is split; 0 → default (64 MiB)
}

type Node struct {
	id        *pb.NodeIdentity
	addr      string
	deadAfter time.Duration

	engine      storage.Engine
	clock       *hlc.Clock
	rpcServer   *rpc.Server
	conns       *rpc.Context
	sqlListener net.Listener // nil if there is no SQLAddr
	sqlServer   *pgwire.Server

	stopper           *Stopper
	heartbeatInterval time.Duration
	gossip            *gossip.Gossip
	liveness          *liveness.NodeLiveness
	clockMonitor      *rpc.RemoteClockMonitor
	addresses         *addressBook
	firstRange        atomic.Pointer[pb.RangeDescriptor] // the newest one heard of

	store     *kvserver.Store
	router    *router.Router
	db        *txncoord.DB
	placement *placement.Manager
}

// NewNode prepares a node. If it is a new one, it becomes a member of its cluster.
func NewNode(cfg NodeConfig) (_ *Node, err error) {
	if cfg.JoinTimeout == 0 {
		cfg.JoinTimeout = 30 * time.Second
	}
	if cfg.MaxOffset == 0 {
		cfg.MaxOffset = 500 * time.Millisecond
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = time.Second
	}
	if cfg.DeadAfter == 0 {
		cfg.DeadAfter = 30 * time.Second
	}

	n := &Node{
		deadAfter:         cfg.DeadAfter,
		clock:             hlc.NewClock(hlc.SystemWallClock(), cfg.MaxOffset),
		stopper:           NewStopper(),
		heartbeatInterval: cfg.HeartbeatInterval,
		clockMonitor:      rpc.NewRemoteClockMonitor(cfg.MaxOffset),
	}
	defer func() {
		if err != nil {
			n.release()
		}
	}()
	engine, err := lsm.OpenLSM(lsm.LSMOptions{Dir: cfg.DataDir})
	if err != nil {
		return nil, fmt.Errorf("open engine: %w", err)
	}
	n.engine = engine
	if n.id, err = identify(n.engine, cfg.JoinAddrs, cfg.JoinTimeout); err != nil {
		return nil, err
	}
	if n.rpcServer, err = rpc.NewServer(cfg.Addr, n.id.ClusterId); err != nil {
		return nil, fmt.Errorf("listen for other nodes: %w", err)
	}
	if cfg.SQLAddr != "" {
		if n.sqlListener, err = net.Listen("tcp", cfg.SQLAddr); err != nil {
			return nil, fmt.Errorf("listen for SQL clients: %w", err)
		}
	}
	n.addr = reachableAt(cfg.Addr, n.rpcServer.Addr())
	n.conns = rpc.NewContext(n.id.ClusterId)
	if n.addresses, err = openAddressBook(n.engine, n.conns); err != nil {
		return nil, fmt.Errorf("read the addresses of other nodes: %w", err)
	}

	n.gossip = gossip.New(n.id.NodeId, n.addr, n.conns, n.stopper, cfg.HeartbeatInterval)
	for _, addr := range cfg.JoinAddrs {
		n.gossip.AddPeer(addr)
	}
	for _, addr := range n.addresses.all() {
		n.gossip.AddPeer(addr)
	}
	n.gossip.RegisterCallback(gossip.KeyNodeDescPrefix, func(_ string, val []byte) {
		desc := &pb.NodeDescriptor{}
		if err := proto.Unmarshal(val, desc); err == nil {
			n.meet(desc)
		}
	})
	n.gossip.RegisterCallback(gossip.KeyFirstRange, func(_ string, val []byte) {
		desc := &pb.RangeDescriptor{}
		if err := proto.Unmarshal(val, desc); err == nil {
			n.learnFirstRange(desc)
		}
	})
	n.liveness = liveness.New(n.id.NodeId, n.engine, n.clock, n.gossip, n.stopper, cfg.HeartbeatInterval)

	n.router = router.New(n)
	n.store = kvserver.NewStore(kvserver.StoreConfig{
		NodeID:    n.id.NodeId,
		Engine:    n.engine,
		Clock:     n.clock,
		Transport: newRaftTransport(n.addresses, n.stopper),
		Sender:    n.router,
	})
	n.db = txncoord.NewDB(n.router, n.clock)
	n.placement = placement.New(placement.Config{
		Store:         n.store,
		DB:            n.db,
		AnnounceFirst: n.announceFirstRange,
		Nodes:         n.placementNodes,
		MaxRangeBytes: cfg.MaxRangeBytes,
		Turn:          3 * cfg.HeartbeatInterval, // it takes one until a new load is announced, and one until it arrives
	})

	srv := n.rpcServer.GRPCServer()
	pb.RegisterInternalServer(srv, &internalService{HeartbeatService: rpc.NewHeartbeatService(n.clock, n.id.NodeId), node: n})
	pb.RegisterGossipServiceServer(srv, n.gossip)
	pb.RegisterRaftServiceServer(srv, &raftService{store: n.store})
	return n, nil
}

// reachableAt returns the address to tell others: the one that was asked for, with the port
// that it has got. Unless that names a host, all nodes are on this machine.
func reachableAt(asked, got string) string {
	host, _, _ := net.SplitHostPort(asked)
	_, port, _ := net.SplitHostPort(got)
	if ip := net.ParseIP(host); host == "" || ip != nil && ip.IsUnspecified() {
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, port)
}

func (n *Node) Start() {
	// Have something to say before the first round of gossip. That also supersedes what others
	// may still know about this node, such as an address that it had earlier.
	self := &pb.NodeDescriptor{NodeId: n.id.NodeId, Address: n.addr}
	n.meet(self)
	n.announce(gossip.MakeNodeDescKey(self.NodeId), self)
	n.liveness.Start()
	n.rpcServer.Start()
	n.gossip.Start()

	n.regularly(n.announceLoad)
	n.regularly(n.measureClocks)
	n.regularly(n.logMembers())
	n.stopper.RunWorker(func() {
		if err := n.startStore(); err != nil {
			log.Printf("node %d: no data is served: %v", n.id.NodeId, err)
			return
		}
		n.placement.Run(n.stopper.Context())
	})
	if n.sqlListener != nil {
		n.sqlServer = pgwire.Serve(n.sqlListener, n.db)
	}
}

// regularly calls f now and then once per heartbeat.
func (n *Node) regularly(f func()) {
	n.stopper.RunWorker(func() {
		ticker := time.NewTicker(n.heartbeatInterval)
		defer ticker.Stop()
		for {
			f()
			select {
			case <-ticker.C:
			case <-n.stopper.ShouldStop():
				return
			}
		}
	})
}

// startStore brings up the replicas that this node has.
func (n *Node) startStore() error {
	if len(n.addresses.all()) > 1 {
		// Before we went down we may have helped a leader serve a read at a timestamp our
		// clock has not reached yet. Taking part in elections before then could give a range
		// a leader that writes below that read.
		select {
		case <-time.After(n.clock.MaxOffset()):
		case <-n.stopper.ShouldStop():
			return nil
		}
	}
	return n.store.Start()
}

// Self implements router.Nodes.
func (n *Node) Self() int32 { return n.id.NodeId }

// Send implements router.Nodes.
func (n *Node) Send(ctx context.Context, node int32, req *pb.BatchRequest) (*pb.BatchResponse, error) {
	if node == n.id.NodeId {
		return n.store.Send(ctx, req)
	}
	conn, err := n.addresses.dial(node)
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
	n.announce(gossip.KeyFirstRange, desc)
}

// measureClocks compares the clocks of the other nodes with that of this one.
func (n *Node) measureClocks() {
	ctx, cancel := context.WithTimeout(n.stopper.Context(), n.heartbeatInterval)
	defer cancel()
	var measurements sync.WaitGroup
	for id := range n.addresses.all() {
		if id == n.id.NodeId {
			continue
		}
		measurements.Go(func() {
			conn, err := n.addresses.dial(id)
			if err != nil {
				return
			}
			from, offset, err := rpc.MeasureOffsetFromClient(ctx, pb.NewInternalClient(conn), n.clock, n.id.NodeId)
			if err != nil {
				return
			}
			n.clockMonitor.UpdateOffset(from, offset)
			if !n.clockMonitor.IsHealthy(from) {
				log.Printf("the clock of node %d differs by %v from the one of this node, more than what is needed for correct results", from, offset.Offset)
			}
		})
	}
	measurements.Wait()
}

func (n *Node) Stop() {
	if n.sqlServer != nil {
		n.sqlServer.Close()
	}
	n.db.Close()
	// Order matters. Background workers go first, because one of them starts the store.
	// Then the store, which writes to the engine, and the engine last.
	n.stopper.Stop()
	n.store.Stop()
	n.release()
}

// release closes what NewNode has opened, as far as it got.
func (n *Node) release() {
	if n.sqlListener != nil {
		n.sqlListener.Close()
	}
	if n.rpcServer != nil {
		n.rpcServer.Stop()
	}
	if n.conns != nil {
		n.conns.Close()
	}
	if n.engine != nil {
		n.engine.Close()
	}
}

func (n *Node) NodeID() NodeID       { return NodeID(n.id.NodeId) }
func (n *Node) ClusterID() ClusterID { return ClusterID(n.id.ClusterId) }

// RPCAddr returns the address that other nodes can connect to.
func (n *Node) RPCAddr() string { return n.addr }

// SQLAddr returns the address that PostgreSQL clients can connect to.
func (n *Node) SQLAddr() string { return n.sqlListener.Addr().String() }

// DB runs transactions with this node as their coordinator.
func (n *Node) DB() *txncoord.DB { return n.db }
