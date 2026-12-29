package raft

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/duchm1606/ducklingdb/internal/storage/lsm"
)

// testNode is a replica as a host would run it. Its state machine is the list of
// commands it has applied. One made by membersCommand changes the members of the group.
type testNode struct {
	*RawNode
	t       *testing.T
	storage *LogStorage
	founder []uint64 // the voters before any change
	machine []string
	// received is the state machine that comes with a MsgSnap that is being stepped.
	received []string
}

// newTestNode returns a node with these entries on disk. If they do not start at 1, the
// ones before have been discarded, in the term of the first.
func newTestNode(t *testing.T, id uint64, voters []uint64, term uint64, entries ...Entry) *testNode {
	t.Helper()
	eng, err := lsm.OpenLSM(lsm.LSMOptions{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { eng.Close() })
	n := &testNode{t: t, founder: voters}
	if n.storage, err = OpenLogStorage(eng, []byte("group/")); err != nil {
		t.Fatal(err)
	}
	rd := Ready{HardState: HardState{Term: term}, Entries: entries}
	if len(entries) > 0 && entries[0].Index > 1 {
		rd.Snapshot = SnapshotMetadata{Index: entries[0].Index - 1, Term: entries[0].Term}
		rd.HardState.Commit = rd.Snapshot.Index
	}
	b := eng.NewBatch()
	if err := n.storage.StageReady(b, rd); err != nil {
		t.Fatal(err)
	}
	if err := b.CommitNoSync(); err != nil {
		t.Fatal(err)
	}
	n.start(id)
	return n
}

func (n *testNode) start(id uint64) {
	n.t.Helper()
	var err error
	if n.RawNode, err = NewRawNode(id, membersAfter(n.founder, n.machine), n.storage); err != nil {
		n.t.Fatal(err)
	}
}

const membersPrefix = "members "

func membersCommand(m Members) []byte {
	data, _ := json.Marshal(m) // cannot fail
	return append([]byte(membersPrefix), data...)
}

// membersAfter returns the members of a group that had these voters at first and has
// executed the commands.
func membersAfter(founder []uint64, commands []string) (m Members) {
	for _, c := range slices.Backward(commands) {
		if data, ok := strings.CutPrefix(c, membersPrefix); ok {
			json.Unmarshal([]byte(data), &m)
			return m
		}
	}
	return Members{Voters: founder}
}

// restart makes the node forget everything that is not on disk.
func (n *testNode) restart() {
	n.t.Helper()
	var err error
	if n.storage, err = OpenLogStorage(n.storage.eng, n.storage.prefix); err != nil {
		n.t.Fatal(err)
	}
	n.start(n.id)
}

// process does what Ready asks for, except for sending messages.
func (n *testNode) process() Ready {
	n.t.Helper()
	rd, err := n.Ready()
	if err != nil {
		n.t.Fatal(err)
	}
	b := n.storage.eng.NewBatch()
	if err := n.storage.StageReady(b, rd); err != nil {
		n.t.Fatal(err)
	}
	if !rd.Snapshot.IsEmpty() {
		n.machine = slices.Clone(n.received)
	}
	for _, e := range rd.CommittedEntries {
		if len(e.Data) > 0 {
			n.machine = append(n.machine, string(e.Data))
		}
		if err := n.storage.StageApplied(b, e.Index); err != nil {
			n.t.Fatal(err)
		}
	}
	if err := b.CommitNoSync(); err != nil {
		n.t.Fatal(err)
	}
	n.Advance(rd)
	if now := membersAfter(n.founder, n.machine); !reflect.DeepEqual(now, n.members) {
		n.SetMembers(now)
	}
	return rd
}

// compact discards the log up to index.
func (n *testNode) compact(index uint64) {
	n.t.Helper()
	b := n.storage.eng.NewBatch()
	if err := n.storage.StageCompact(b, index); err != nil {
		n.t.Fatal(err)
	}
	if err := b.CommitNoSync(); err != nil {
		n.t.Fatal(err)
	}
}

// testNetwork connects nodes. Messages are delivered at once, and in order.
type testNetwork struct {
	nodes map[uint64]*testNode
	// partitioned nodes keep ticking (so they still time out and campaign) but
	// their inbound and outbound messages are dropped, modelling a node whose
	// network link is cut while its process keeps running.
	partitioned map[uint64]bool
	snapshots   int // delivered
}

func newTestNetwork(t *testing.T, ids ...uint64) *testNetwork {
	nt := &testNetwork{nodes: make(map[uint64]*testNode), partitioned: make(map[uint64]bool)}
	for _, id := range ids {
		nt.nodes[id] = newTestNode(t, id, slices.Clone(ids), 0)
	}
	return nt
}

// partition cuts node id off from the rest of the network.
func (nt *testNetwork) partition(id uint64) { nt.partitioned[id] = true }

// heal restores node id's network link.
func (nt *testNetwork) heal(id uint64) { delete(nt.partitioned, id) }

// deliverReady sends all messages produced by a node after a Tick or Step.
func (nt *testNetwork) deliverReady(id uint64) {
	n := nt.nodes[id]
	if !n.HasReady() {
		return
	}
	rd := n.process()
	for _, m := range rd.Messages {
		if !nt.partitioned[id] && !nt.partitioned[m.To] {
			nt.nodes[m.To].Step(m)
		}
	}
	for _, to := range rd.NeedSnapshot {
		m, ok := n.StartSnapshot(to)
		if !ok {
			continue
		}
		arrives := !nt.partitioned[id] && !nt.partitioned[to]
		if arrives {
			nt.nodes[to].received = slices.Clone(n.machine)
			nt.nodes[to].Step(m)
			nt.deliverReady(to)
			nt.snapshots++
		}
		n.SnapshotSent(m, arrives)
	}
}

// tickAll ticks every node and delivers resulting messages.
func (nt *testNetwork) tickAll() {
	for _, n := range nt.nodes {
		n.Tick()
	}
	for id := range nt.nodes {
		nt.deliverReady(id)
	}
}

// settle runs until there is nothing left to do without a tick.
func (nt *testNetwork) settle() {
	for busy := true; busy; {
		busy = false
		for id, n := range nt.nodes {
			if n.HasReady() {
				nt.deliverReady(id)
				busy = true
			}
		}
	}
}
