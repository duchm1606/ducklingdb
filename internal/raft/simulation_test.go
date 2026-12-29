package raft

import (
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"testing"
)

// A group runs over a network that loses, repeats, delays and reorders messages, while
// nodes restart and discard their logs, and others replace them. All state machines have to
// go through the same states, and a read must see every command that was acknowledged
// before it. Nodes that were removed go on, as they need not know.
func TestReplicasAgreeOnABadNetwork(t *testing.T) {
	const seeds = 20
	var total simulationStats
	var mu sync.Mutex
	t.Run("seed", func(t *testing.T) {
		for seed := range int64(seeds) {
			t.Run(fmt.Sprint(seed), func(t *testing.T) {
				t.Parallel()
				s := newSimulation(t, seed, 1, 2, 3, 4, 5)
				s.run()
				mu.Lock()
				defer mu.Unlock()
				total.add(s.stats())
			})
		}
	})
	if total.acked < 50*seeds || total.served < 20*seeds || total.changes < 5*seeds || total.snapshots < seeds {
		t.Errorf("not much of a test: %+v", total)
	}
}

// simulationStats tell whether a simulation had enough to do.
type simulationStats struct{ acked, served, changes, snapshots int }

func (t *simulationStats) add(s simulationStats) {
	t.acked += s.acked
	t.served += s.served
	t.changes += s.changes
	t.snapshots += s.snapshots
}

func (s *simulation) stats() simulationStats {
	out := simulationStats{acked: s.acked, served: s.served}
	for _, c := range s.history {
		if strings.HasPrefix(c, membersPrefix) {
			out.changes++
		}
	}
	for _, n := range s.nodes {
		if n.storage.start.Index > 0 {
			out.snapshots++
		}
	}
	return out
}

type simulation struct {
	t     *testing.T
	rnd   *rand.Rand
	nodes []*testNode
	calm  bool // the network works

	underWay []delivery
	history  []string // the longest state machine seen; all others are a prefix
	acked    int      // that many commands of it have been acknowledged
	proposed int
	reads    map[readKey]int // to what acked was when they were requested
	served   int

	proposedMembers map[*testNode]uint64 // the index of the last change that a node has proposed
}

type delivery struct {
	m     Message
	state []string // for a snapshot
}

type readKey struct{ node, term, seq uint64 }

func newSimulation(t *testing.T, seed int64, ids ...uint64) *simulation {
	s := &simulation{t: t, rnd: rand.New(rand.NewSource(seed)), reads: make(map[readKey]int),
		proposedMembers: make(map[*testNode]uint64)}
	for _, id := range ids {
		s.nodes = append(s.nodes, newTestNode(t, id, ids, 0))
	}
	return s
}

func (s *simulation) run() {
	for range 15000 {
		s.step()
	}

	// Once the network works, everybody gets everything.
	s.calm = true
	for range 5000 {
		s.step()
	}
	for id := range membersAfter(s.nodes[0].founder, s.history).all() {
		if n := s.nodes[id-1]; !slices.Equal(n.machine, s.history) {
			s.t.Errorf("node %d has %d commands in the end, want %d", n.id, len(n.machine), len(s.history))
		}
	}
}

func (s *simulation) step() {
	n := s.nodes[s.rnd.Intn(len(s.nodes))]
	switch k := s.rnd.Intn(100); {
	case k < 15:
		n.Tick()
	case k < 25 && !s.calm:
		s.proposed++
		n.Propose(fmt.Appendf(nil, "command %d", s.proposed))
	case k < 30:
		if seq, err := n.ReadIndex(); err == nil {
			s.reads[readKey{n.id, n.term, seq}] = s.acked
		}
	case k < 32:
		if index := n.CompactableIndex(); index >= n.storage.FirstIndex() {
			n.compact(index)
		}
	case k == 32 && !s.calm && s.rnd.Intn(4) == 0:
		n.restart()
	case k == 33 && !s.calm && s.rnd.Intn(4) == 0:
		voters := n.members.Voters
		n.TransferLeader(voters[s.rnd.Intn(len(voters))])
	case k < 37 && !s.calm:
		s.changeMembers(n)
	default:
		s.deliver()
	}
	s.process(n)
}

// changeMembers has n propose another list of members, if it leads and the rules allow it.
func (s *simulation) changeMembers(n *testNode) {
	term, err := n.log.term(n.log.applied)
	if n.state != StateLeader || err != nil || term != n.term || n.log.applied < s.proposedMembers[n] {
		return
	}
	next := Members{Voters: slices.Clone(n.members.Voters), Learners: slices.Clone(n.members.Learners)}
	pick := func(ids []uint64) (id uint64, rest []uint64) {
		i := s.rnd.Intn(len(ids))
		return ids[i], slices.Delete(ids, i, i+1)
	}
	var id uint64
	switch k := s.rnd.Intn(4); {
	case k == 0 && len(next.Learners) < 2 && len(s.nodes) < 15:
		id = uint64(len(s.nodes) + 1)
		s.nodes = append(s.nodes, newTestNode(s.t, id, n.founder, 0))
		next.Learners = append(next.Learners, id)
	case k == 1 && len(next.Learners) > 0:
		if id, next.Learners = pick(next.Learners); !n.KeepsUp(id) {
			return
		}
		next.Voters = append(next.Voters, id)
	case k == 2 && len(next.Voters) > 2:
		if id, next.Voters = pick(next.Voters); id == n.id {
			return
		}
	case k == 3 && len(next.Learners) > 1:
		_, next.Learners = pick(next.Learners)
	default:
		return
	}
	if index, _, err := n.Propose(membersCommand(next)); err == nil {
		s.proposedMembers[n] = index
	}
}

func (s *simulation) deliver() {
	if len(s.underWay) == 0 {
		return
	}
	// Mostly in order.
	i := 0
	if !s.calm && s.rnd.Intn(4) == 0 {
		i = s.rnd.Intn(len(s.underWay))
	}
	d := s.underWay[i]
	fate := s.rnd.Intn(100)
	if s.calm {
		fate = 100
	}
	if fate >= 5 { // else it arrives again later
		s.underWay = slices.Delete(s.underWay, i, i+1)
	}
	lost := fate >= 5 && fate < 15
	to := s.nodes[d.m.To-1]
	if !lost {
		to.received = d.state
		to.Step(d.m)
		s.process(to)
	}
	if d.m.Type == MsgSnap && fate >= 5 {
		from := s.nodes[d.m.From-1]
		from.SnapshotSent(d.m, !lost)
		s.process(from)
	}
}

func (s *simulation) process(n *testNode) {
	for n.HasReady() {
		rd := n.process()
		for _, m := range rd.Messages {
			s.underWay = append(s.underWay, delivery{m: m})
		}
		for _, to := range rd.NeedSnapshot {
			if m, ok := n.StartSnapshot(to); ok {
				s.underWay = append(s.underWay, delivery{m: m, state: slices.Clone(n.machine)})
			}
		}

		common := min(len(n.machine), len(s.history))
		if !slices.Equal(n.machine[:common], s.history[:common]) {
			s.t.Fatalf("node %d has applied %q, another one %q", n.id, n.machine, s.history)
		}
		if len(n.machine) > len(s.history) {
			s.history = slices.Clone(n.machine)
		}
		if n.state == StateLeader {
			s.acked = max(s.acked, len(n.machine))
		}
		for _, r := range rd.ReadStates {
			// Everything committed is applied at once here, so the read is served now.
			if n.log.applied < r.Index {
				s.t.Fatalf("applied %d, less than the %d that was committed", n.log.applied, r.Index)
			}
			if want := s.reads[readKey{n.id, n.term, r.Seq}]; len(n.machine) < want {
				s.t.Fatalf("a read on node %d sees %d commands, but %d were acknowledged before", n.id, len(n.machine), want)
			}
			s.served++
		}
	}
}
