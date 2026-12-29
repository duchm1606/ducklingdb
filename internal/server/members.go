package server

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/duchm1606/ducklingdb/internal/gossip"
	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/kv/placement"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/rpc"
	"github.com/duchm1606/ducklingdb/internal/storage"
)

var errUnknownNode = errors.New("its address is not known yet")

// addressBook knows where to reach the nodes of the cluster. It learns that from gossip, and
// keeps it on disk. So when all nodes have been down, any of them find each other again, not
// only with the one that they joined through.
type addressBook struct {
	engine storage.Engine
	conns  *rpc.Context

	mu    sync.RWMutex
	addrs map[int32]string
}

var keyAddresses = keys.Local("addresses")

func openAddressBook(engine storage.Engine, conns *rpc.Context) (*addressBook, error) {
	b := &addressBook{engine: engine, conns: conns, addrs: make(map[int32]string)}
	data, err := engine.Get(keyAddresses)
	if errors.Is(err, storage.ErrKeyNotFound) {
		return b, nil
	}
	if err == nil {
		err = json.Unmarshal(data, &b.addrs)
	}
	return b, err
}

func (b *addressBook) enter(node int32, addr string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.addrs[node] == addr {
		return nil
	}
	b.addrs[node] = addr
	data, err := json.Marshal(b.addrs)
	if err != nil {
		return err
	}
	return b.engine.Put(keyAddresses, data)
}

// all returns the addresses of all nodes, by ID.
func (b *addressBook) all() map[int32]string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return maps.Clone(b.addrs)
}

func (b *addressBook) dial(node int32) (*grpc.ClientConn, error) {
	b.mu.RLock()
	addr := b.addrs[node]
	b.mu.RUnlock()
	if addr == "" {
		return nil, errUnknownNode
	}
	return b.conns.GRPCDialNode(addr)
}

// meet makes a node that others know known to this one.
func (n *Node) meet(desc *pb.NodeDescriptor) {
	n.gossip.AddPeer(desc.Address)
	if err := n.addresses.enter(desc.NodeId, desc.Address); err != nil {
		log.Printf("could not store the address of node %d: %v", desc.NodeId, err)
	}
}

// Members returns what this node knows about all nodes of the cluster, by ID.
func (n *Node) Members() []*pb.NodeStatus {
	var out []*pb.NodeStatus
	for id, addr := range n.addresses.all() {
		s := &pb.NodeStatus{NodeId: id, Address: addr}
		switch {
		case n.liveness.IsLive(id):
		case n.liveness.SilentFor(id) > n.deadAfter:
			s.State = pb.NodeStatus_DEAD
		default:
			s.State = pb.NodeStatus_SILENT
		}
		if info, ok := n.gossip.GetInfo(gossip.MakeStoreDescKey(id)); ok {
			var desc pb.StoreDescriptor
			if err := proto.Unmarshal(info.Value, &desc); err == nil {
				s.Load = desc.Capacity
			}
		}
		out = append(out, s)
	}
	slices.SortFunc(out, func(a, b *pb.NodeStatus) int { return cmp.Compare(a.NodeId, b.NodeId) })
	return out
}

// placementNodes is Members in the words of package placement.
func (n *Node) placementNodes() map[int32]placement.NodeStatus {
	out := make(map[int32]placement.NodeStatus)
	for _, m := range n.Members() {
		out[m.NodeId] = placement.NodeStatus{
			Live:  m.State == pb.NodeStatus_LIVE,
			Dead:  m.State == pb.NodeStatus_DEAD,
			Leads: int(m.Load.GetLeads()),
		}
	}
	return out
}

// announceLoad tells the others how much this node has to do.
func (n *Node) announceLoad() {
	desc := &pb.StoreDescriptor{StoreId: n.id.NodeId, NodeId: n.id.NodeId, Capacity: n.store.Load()}
	n.announce(gossip.MakeStoreDescKey(n.id.NodeId), desc)
}

func (n *Node) announce(key string, m proto.Message) {
	data, err := proto.Marshal(m)
	if err != nil {
		panic(fmt.Sprintf("a message that consists of numbers and addresses cannot be encoded: %v", err))
	}
	n.gossip.AddInfo(key, data, 0)
}

// logMembers returns a function that logs how the members have changed since its last call.
func (n *Node) logMembers() func() {
	known := make(map[int32]pb.NodeStatus_State)
	return func() {
		for _, m := range n.Members() {
			if state, ok := known[m.NodeId]; !ok || state != m.State {
				known[m.NodeId] = m.State
				log.Printf("node %d at %s is %s", m.NodeId, m.Address, m.State)
			}
		}
	}
}
