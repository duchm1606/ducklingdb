package server

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/duchm1606/ducklingdb/internal/client"
	"github.com/duchm1606/ducklingdb/internal/gossip"
	"github.com/duchm1606/ducklingdb/internal/kv/kvserver"
	"github.com/duchm1606/ducklingdb/internal/kv/kvserver/liveness"
	"github.com/duchm1606/ducklingdb/internal/kv/txncoord"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/raft"
	"github.com/duchm1606/ducklingdb/internal/rpc"
	"github.com/duchm1606/ducklingdb/internal/sql/executor"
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
	Addr              string
	DataDir           string
	JoinAddrs         []string
	Peers             []string
	MaxOffset         time.Duration
	NodeID            NodeID
	LivenessThreshold time.Duration // 0 → default (5s)
	HeartbeatInterval time.Duration // 0 → default (1s)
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
	kvClient     *client.Client // reaches the leader, which may be this node
	db           *txncoord.DB

	heartbeatInterval time.Duration

	replica      *kvserver.Replica
	replicaMu    sync.RWMutex
	addrToNodeID map[string]uint64
	addrMu       sync.RWMutex
	peerAddrs    []string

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

	rpcCtx := rpc.NewContext()

	var nodeID NodeID
	var clusterID ClusterID
	if cfg.NodeID != 0 {
		nodeID = cfg.NodeID
	} else {
		state, err := InitNode(engine, rpcCtx, cfg.JoinAddrs)
		if err != nil {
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
		heartbeatInterval:  cfg.HeartbeatInterval,
		addrToNodeID:       make(map[string]uint64),
		peerAddrs:          cfg.Peers,
		peerResolveTimeout: defaultPeerResolveTimeout,
	}

	n.kvClient = client.New(append([]string{srv.Addr()}, cfg.Peers...)...)
	n.db = txncoord.NewDB(n.kvClient, clock)

	// Seed own address into the map.
	n.addrMu.Lock()
	n.addrToNodeID[nodeAddr] = uint64(nodeID)
	n.addrMu.Unlock()

	// Register gossip callback to populate addrToNodeID when node descriptors arrive.
	g.RegisterCallback(gossip.KeyNodeDescPrefix, func(key string, val []byte) {
		var nd pb.NodeDescriptor
		if err := proto.Unmarshal(val, &nd); err != nil {
			return
		}
		n.addrMu.Lock()
		n.addrToNodeID[nd.Address] = uint64(nd.NodeId)
		n.addrMu.Unlock()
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

	raftSvc := &raftServiceServer{node: n}
	pb.RegisterRaftServiceServer(srv.GRPCServer(), raftSvc)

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

	n.startRaftReplica()
}

// startRaftReplica brings up this node's Replica.
//
// A node always gets a Replica now, including a single-node cluster, which
// becomes a one-peer Raft group. There is no "no peers means no consensus"
// mode: previously a node started with no peers wrote straight to local MVCC,
// so whether a write was replicated depended on how the process was launched.
func (n *Node) startRaftReplica() {
	// No peers to discover — build the group synchronously so the node is
	// never briefly writable without Raft.
	if len(n.peerAddrs) == 0 {
		n.initReplica([]uint64{uint64(n.id)})
		return
	}
	// A group that has formed before does not need all its members back to find
	// out who they are, only a quorum to make progress.
	if ids, err := loadRaftGroup(n.engine, n.peerAddrs); err != nil {
		log.Printf("[raft] ignoring stored group membership: %v", err)
	} else if ids != nil {
		n.addrMu.Lock()
		for i, addr := range n.peerAddrs {
			n.addrToNodeID[addr] = ids[i]
		}
		n.addrMu.Unlock()
		n.stopper.RunWorker(func() {
			// Before we went down we may have helped a leader serve a read at a
			// timestamp our clock has not reached yet. Taking part in elections before
			// then could give the group a leader that writes below that read.
			select {
			case <-time.After(n.clock.MaxOffset()):
				n.initReplica(ids)
			case <-n.stopper.ShouldStop():
			}
		})
		return
	}
	n.stopper.RunWorker(func() {
		// Retry with backoff rather than giving up. Returning after one failed
		// attempt left getReplica() nil forever, so a node that merely started
		// before its peers became permanently unable to accept writes —
		// "never ready" instead of "not ready yet".
		backoff := 500 * time.Millisecond
		const maxBackoff = 10 * time.Second
		for {
			peerIDs, err := n.waitForPeerIDs(n.peerResolveTimeout)
			if err == nil {
				err = saveRaftGroup(n.engine, n.peerAddrs, peerIDs)
			}
			if err == nil {
				n.initReplica(peerIDs)
				return
			}
			log.Printf("[raft] could not form the group (retrying in %s): %v", backoff, err)
			select {
			case <-time.After(backoff):
			case <-n.stopper.ShouldStop():
				return
			}
			if backoff < maxBackoff {
				backoff *= 2
			}
		}
	})
}

func (n *Node) initReplica(peerIDs []uint64) {
	log.Printf("[raft] starting replica id=%d peers=%v", n.id, peerIDs)
	storage := raft.NewLSMLogStorage(n.engine)
	rn := raft.NewRawNode(uint64(n.id), peerIDs, storage)
	transport := newRaftTransport(uint64(n.id), n.nodeAddress, n.rpcContext, n.stopper)
	r := kvserver.NewReplica(uint64(n.id), rn, storage, n.engine, n.clock, transport.send)
	n.replicaMu.Lock()
	n.replica = r
	n.replicaMu.Unlock()
	r.Start()
	log.Printf("[raft] replica started")
}

// WaitForLeader blocks until this node's Raft group has a leader, or the
// timeout expires. Writes are rejected until then, so tests and clients that
// write immediately after Start need this.
func (n *Node) WaitForLeader(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if r := n.getReplica(); r != nil && r.Lead() != 0 {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

func (n *Node) waitForPeerIDs(timeout time.Duration) ([]uint64, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		n.addrMu.RLock()
		found := make([]uint64, 0, len(n.peerAddrs))
		allFound := true
		for _, addr := range n.peerAddrs {
			id, ok := n.addrToNodeID[addr]
			if !ok {
				allFound = false
				break
			}
			found = append(found, id)
		}
		n.addrMu.RUnlock()
		if allFound {
			return found, nil
		}
		select {
		case <-time.After(200 * time.Millisecond):
		case <-n.stopper.ShouldStop():
			return nil, errors.New("node is stopping")
		}
	}
	return nil, fmt.Errorf("timeout waiting for peer NodeIDs")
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
	n.db.Close()
	n.kvClient.Close()
	// Order matters. Background workers go first, because one of them creates
	// the replica: afterwards there either is one or never will be. Then the
	// replica, whose loop writes to the engine, and the engine last.
	n.stopper.Stop()
	if r := n.getReplica(); r != nil {
		r.Stop()
	}
	n.rpcServer.Stop()
	n.rpcContext.Close()
	n.engine.Close()
}

func (n *Node) getReplica() *kvserver.Replica {
	n.replicaMu.RLock()
	defer n.replicaMu.RUnlock()
	return n.replica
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

// nodeAddress resolves a NodeID to a dialable address via the gossiped node
// descriptors. Returns "" when the node is unknown (id 0, or not yet observed in
// gossip) — a client looking for the leader should then retry, not redirect.
func (n *Node) nodeAddress(id uint64) string {
	if id == 0 {
		return ""
	}
	n.addrMu.RLock()
	defer n.addrMu.RUnlock()
	for addr, nid := range n.addrToNodeID {
		if nid == id {
			return addr
		}
	}
	return ""
}
func (n *Node) Descriptor() *pb.NodeDescriptor        { return n.desc }
func (n *Node) Engine() storage.Engine                { return n.engine }
func (n *Node) Clock() *hlc.Clock                     { return n.clock }
func (n *Node) RPCAddr() string                       { return n.rpcServer.Addr() }
func (n *Node) RPCContext() *rpc.Context              { return n.rpcContext }
func (n *Node) Gossip() *gossip.Gossip                { return n.gossip }
func (n *Node) Liveness() *liveness.NodeLiveness      { return n.liveness }
func (n *Node) ClockMonitor() *rpc.RemoteClockMonitor { return n.clockMonitor }
func (n *Node) Stopper() *Stopper                     { return n.stopper }

// DB runs transactions with this node as their coordinator.
func (n *Node) DB() *txncoord.DB { return n.db }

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

// errReplicaNotReady is returned while the Raft group is still forming. It is
// deliberately an error rather than a fall-back to a local write: a silent
// fall-back is how unreplicated data used to get accepted during the first
// seconds of a cluster's life, only to be overwritten by the Raft log later.
//
// It is a gRPC codes.Unavailable status — the standard "transient, retry later"
// signal — and both Batch and ExecSQL return it that way. Previously Batch
// surfaced it as a transport error while ExecSQL folded it in-band into
// SQLResponse.Error; that split is unified here (S7).
var errReplicaNotReady = status.Error(codes.Unavailable, "raft replica not ready on this node")

// redirect points the client to the leader. It leaves the address empty if this
// node does not know the leader, as during an election; the client then waits and
// tries again.
func (s *nodeServer) redirect(r *kvserver.Replica) *pb.NotLeaderError {
	leader := r.Lead()
	if leader == uint64(s.node.NodeID()) {
		return &pb.NotLeaderError{} // we were asked before our term began, or after it ended
	}
	return &pb.NotLeaderError{
		LeaderNodeId:  leader,
		LeaderAddress: s.node.nodeAddress(leader),
	}
}

// unavailable reports that a request got no answer although nothing was wrong with
// it, using the code that tells clients so.
func unavailable(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	return status.Error(codes.Unavailable, err.Error())
}

// Batch serves the KV API. Only the leader does; see kvserver.Replica.Send.
func (s *nodeServer) Batch(ctx context.Context, req *pb.BatchRequest) (*pb.BatchResponse, error) {
	r := s.node.getReplica()
	if r == nil {
		return nil, errReplicaNotReady
	}
	resp, err := r.Send(ctx, req)
	switch {
	case errors.Is(err, kvserver.ErrNotLeader):
		return &pb.BatchResponse{NotLeader: s.redirect(r)}, nil
	case err != nil:
		return nil, unavailable(err)
	default:
		return resp, nil
	}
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

func (s *nodeServer) ExecSQL(ctx context.Context, req *pb.SQLRequest) (*pb.SQLResponse, error) {
	r := s.node.getReplica()
	if r == nil {
		// No silent fall-back to a direct engine write: that accepted
		// unreplicated data while the Raft group was still forming. Surfaced as
		// a transport error (codes.Unavailable), the same way Batch does.
		return nil, errReplicaNotReady
	}
	// Every statement reads: a SELECT its rows, a write the table's schema.
	if err := r.ReadBarrier(ctx); err != nil {
		if errors.Is(err, kvserver.ErrNotLeader) {
			return &pb.SQLResponse{NotLeader: s.redirect(r)}, nil
		}
		return nil, unavailable(err)
	}
	// Use the RPC's context, not the executor's: when the client gives up on a
	// write that cannot reach a quorum, the server should stop waiting too.
	sender := func(_ context.Context, batch *pb.BatchRequest) (*pb.BatchResponse, error) {
		resp, err := r.Send(ctx, batch)
		if err == nil && resp.Error != nil {
			err = errors.New(resp.Error.Message)
		}
		return resp, err
	}
	exec := executor.NewWithSender(s.node.engine, s.node.clock, sender)

	result, err := exec.Execute(req.Sql)
	if err != nil {
		// Leadership lost mid-execution (rare race): same typed redirect as the
		// entry gate, not a bare string.
		if errors.Is(err, kvserver.ErrNotLeader) {
			return &pb.SQLResponse{NotLeader: s.redirect(r)}, nil
		}
		return &pb.SQLResponse{Error: err.Error()}, nil
	}
	rows := make([]*pb.SQLRow, len(result.Rows))
	for i, row := range result.Rows {
		rows[i] = &pb.SQLRow{Values: row}
	}
	return &pb.SQLResponse{
		Columns: result.Columns,
		Rows:    rows,
		Message: result.Message,
	}, nil
}
