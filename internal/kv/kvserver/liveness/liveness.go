package liveness

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/duchm1606/ducklingdb/internal/gossip"
	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/storage"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
	"github.com/duchm1606/ducklingdb/internal/util/stop"
)

// missable is how many heartbeats in a row may get lost before a node counts as silent.
const missable = 5

// Liveness is the record written by each node to prove it is alive.
// It is persisted to the engine and gossiped to all peers.
type Liveness struct {
	NodeID     int32         `json:"node_id"`
	Epoch      int64         `json:"epoch"`
	Expiration hlc.Timestamp `json:"expiration"`
}

// IsLive reports whether this record is still within its expiration window.
func (l Liveness) IsLive(now hlc.Timestamp) bool {
	return now.Less(l.Expiration)
}

// NodeLiveness manages the liveness heartbeat for the local node and
// tracks the last known liveness of remote nodes received via gossip.
type NodeLiveness struct {
	nodeID  int32
	engine  storage.Engine
	clock   *hlc.Clock
	gossip  *gossip.Gossip
	stopper *stop.Stopper

	started   hlc.Timestamp
	interval  time.Duration // from one heartbeat to the next
	threshold time.Duration // for how long a heartbeat proves that the node is alive

	mu     sync.Mutex
	self   Liveness
	others map[int32]Liveness
}

// New returns the liveness as seen by a node that sends a heartbeat once per interval,
// like all others do.
func New(
	nodeID int32,
	engine storage.Engine,
	clock *hlc.Clock,
	g *gossip.Gossip,
	stopper *stop.Stopper,
	interval time.Duration,
) *NodeLiveness {
	nl := &NodeLiveness{
		nodeID:    nodeID,
		engine:    engine,
		clock:     clock,
		gossip:    g,
		stopper:   stopper,
		started:   clock.Now(),
		others:    make(map[int32]Liveness),
		interval:  interval,
		threshold: missable * interval,
	}

	// Register gossip callback so remote liveness records are cached locally.
	g.RegisterCallback(gossip.KeyNodeLivenessPrefix, nl.onLivenessGossip)

	return nl
}

// Start sends the first heartbeat, and goes on with that until the stopper stops.
func (nl *NodeLiveness) Start() {
	_ = nl.Heartbeat()
	nl.stopper.RunWorker(func() {
		ticker := time.NewTicker(nl.interval)
		defer ticker.Stop()
		for {
			select {
			case <-nl.stopper.ShouldStop():
				return
			case <-ticker.C:
				_ = nl.Heartbeat()
			}
		}
	})
}

// Heartbeat writes a fresh liveness record to the engine and gossips it.
// The epoch is loaded from the persisted record on the first call (so a
// restarted node continues from its last epoch + 1).
func (nl *NodeLiveness) Heartbeat() error {
	nl.mu.Lock()
	defer nl.mu.Unlock()

	// On the very first heartbeat, read the persisted epoch so that a restart
	// bumps the epoch rather than resetting it to 0.
	if nl.self.Epoch == 0 {
		if existing, err := nl.readFromEngine(nl.nodeID); err == nil {
			nl.self.Epoch = existing.Epoch + 1
		} else {
			nl.self.Epoch = 1
		}
		nl.self.NodeID = nl.nodeID
	}

	now := nl.clock.Now()
	nl.self.Expiration = hlc.Timestamp{
		WallTime: now.WallTime + int64(nl.threshold),
		Logical:  now.Logical,
	}

	if err := nl.writeToEngine(nl.self); err != nil {
		return fmt.Errorf("liveness heartbeat: %w", err)
	}

	data, err := json.Marshal(nl.self)
	if err != nil {
		return err
	}
	nl.gossip.AddInfo(gossip.MakeNodeLivenessKey(nl.nodeID), data, nl.threshold+nl.interval)

	return nil
}

// IsLive returns true if nodeID has a valid, unexpired liveness record.
func (nl *NodeLiveness) IsLive(nodeID int32) bool {
	l, err := nl.GetLiveness(nodeID)
	if err != nil {
		return false
	}
	return l.IsLive(nl.clock.Now())
}

// SilentFor returns for how long a node has not been live, or 0 if it is. A node that was
// never heard of counts as silent since this one has started, as it may have been live
// before.
func (nl *NodeLiveness) SilentFor(nodeID int32) time.Duration {
	since := nl.started
	if l, err := nl.GetLiveness(nodeID); err == nil && since.Less(l.Expiration) {
		since = l.Expiration
	}
	return max(0, time.Duration(nl.clock.Now().WallTime-since.WallTime))
}

// GetLiveness returns the most recent liveness record known for nodeID.
// For the local node it reads from the engine; for remote nodes it uses
// the gossip cache populated by onLivenessGossip.
func (nl *NodeLiveness) GetLiveness(nodeID int32) (Liveness, error) {
	if nodeID == nl.nodeID {
		return nl.readFromEngine(nodeID)
	}

	nl.mu.Lock()
	l, ok := nl.others[nodeID]
	nl.mu.Unlock()

	if !ok {
		return Liveness{}, fmt.Errorf("liveness: no record for node %d", nodeID)
	}
	return l, nil
}

// onLivenessGossip is called by the gossip subsystem whenever a
// node-liveness entry arrives or is updated.
func (nl *NodeLiveness) onLivenessGossip(_ string, val []byte) {
	var l Liveness
	if err := json.Unmarshal(val, &l); err != nil {
		return
	}
	nl.mu.Lock()
	existing, ok := nl.others[l.NodeID]
	if !ok || l.Epoch > existing.Epoch ||
		(l.Epoch == existing.Epoch && existing.Expiration.Less(l.Expiration)) {
		nl.others[l.NodeID] = l
	}
	nl.mu.Unlock()
}

// livenessKey returns the raw engine key for nodeID's liveness record.
func livenessKey(nodeID int32) []byte {
	return keys.Local(fmt.Sprintf("liveness/%d", nodeID))
}

func (nl *NodeLiveness) writeToEngine(l Liveness) error {
	data, err := json.Marshal(l)
	if err != nil {
		return err
	}
	return nl.engine.Put(livenessKey(l.NodeID), data)
}

func (nl *NodeLiveness) readFromEngine(nodeID int32) (Liveness, error) {
	data, err := nl.engine.Get(livenessKey(nodeID))
	if err != nil {
		return Liveness{}, err
	}
	var l Liveness
	if err := json.Unmarshal(data, &l); err != nil {
		return Liveness{}, err
	}
	return l, nil
}
