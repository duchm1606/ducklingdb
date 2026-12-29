package placement

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/kv/kvserver"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
)

// model is a cluster in which every step succeeds at once.
type model struct {
	t      *testing.T
	rnd    *rand.Rand
	nodes  map[int32]NodeStatus // Leads is not kept up to date here
	ranges []*modelRange
	turn   int
}

type modelRange struct {
	*pb.RangeDescriptor
	leader int32
}

func (m *model) status() map[int32]NodeStatus {
	out := make(map[int32]NodeStatus)
	for id, n := range m.nodes {
		out[id] = n
	}
	for _, r := range m.ranges {
		n := out[r.leader]
		n.Leads++
		out[r.leader] = n
	}
	return out
}

func (m *model) describe() ([]*pb.RangeDescriptor, error) {
	var out []*pb.RangeDescriptor
	for _, r := range m.ranges {
		out = append(out, r.RangeDescriptor)
	}
	return out, nil
}

func (m *model) live() (out []int32) {
	for id := range int32(len(m.nodes)) {
		if m.nodes[id+1].Live {
			out = append(out, id+1)
		}
	}
	return out
}

// settle lets one node after the other do what it finds to do, until there is nothing left.
func (m *model) settle() { m.work(1 << 30) }

// work is like settle, but stops after so many steps.
func (m *model) work(limit int) {
	m.t.Helper()
	idle := 0
	for round := 0; idle < 2*len(m.nodes); round++ {
		if round > 10000 {
			m.t.Fatalf("no end in sight, at %v", m.ranges)
		}
		live := m.live()
		turn := live[m.turn%len(live)]
		m.turn++
		steps := 0
		m.rnd.Shuffle(len(live), func(i, j int) { live[i], live[j] = live[j], live[i] })
		for _, self := range live {
			v := &view{self: self, nodes: m.status(), ranges: m.describe}
			for _, r := range m.ranges {
				if r.leader == self && m.tend(v, r, self == turn) {
					steps++
					if limit--; limit == 0 {
						return
					}
				}
			}
		}
		if idle++; steps > 0 {
			idle = 0
		}
	}
}

func (m *model) tend(v *view, r *modelRange, rebalance bool) bool {
	s, err := v.repair(r.RangeDescriptor)
	if err == nil && s.action == nothing && rebalance {
		s, err = v.rebalance(r.RangeDescriptor)
	}
	if err != nil {
		m.t.Fatal(err)
	}
	has := r.Replica(s.node)
	switch s.action {
	case nothing:
		return false
	case add:
		if has != nil || !m.nodes[s.node].Live {
			m.t.Fatalf("adds a replica on node %d to %v", s.node, r)
		}
		r.Replicas = append(r.Replicas, &pb.ReplicaDescriptor{NodeId: s.node, Learner: true})
	case promote:
		if !m.nodes[s.node].Live {
			return false
		}
		has.Learner = false
	case remove:
		if s.node == r.leader {
			m.t.Fatalf("removes the leader, node %d, from %v", s.node, r)
		}
		r.Replicas = slices.DeleteFunc(r.Replicas, func(d *pb.ReplicaDescriptor) bool { return d == has })
	case transfer:
		if has.Learner || !m.nodes[s.node].Live {
			m.t.Fatalf("has node %d lead %v", s.node, r)
		}
		r.leader = s.node
	}
	m.check(r)
	return true
}

// check fails if the range could not go on.
func (m *model) check(r *modelRange) {
	m.t.Helper()
	if voters, _ := membersOf(r.RangeDescriptor); !m.worksWithout(r, 0) || len(voters) > replicas+1 {
		m.t.Fatalf("too few of the voters %v are up, or they are too many", voters)
	}
}

// worksWithout reports whether the range has a quorum if a node fails.
func (m *model) worksWithout(r *modelRange, node int32) bool {
	voters, _ := membersOf(r.RangeDescriptor)
	up := 0
	for _, n := range voters {
		if n != node && m.nodes[n].Live {
			up++
		}
	}
	return up > len(voters)/2
}

// kill stops a node, unless that would be too much for a range. The ranges it leads go to
// others.
func (m *model) kill(node int32) {
	if slices.ContainsFunc(m.ranges, func(r *modelRange) bool { return !m.worksWithout(r, node) }) {
		return
	}
	m.nodes[node] = NodeStatus{Dead: true}
	for _, r := range m.ranges {
		if r.leader == node {
			voters, _ := membersOf(r.RangeDescriptor)
			r.leader = voters[slices.IndexFunc(voters, func(n int32) bool { return m.nodes[n].Live })]
		}
	}
}

// checkBalance fails unless all ranges have what they should, and all nodes about as much.
func (m *model) checkBalance() {
	m.t.Helper()
	live, want := m.live(), replicas
	if len(live) < replicas {
		want = 1
	}
	count := make(map[int32]int)
	for _, r := range m.ranges {
		voters, learner := membersOf(r.RangeDescriptor)
		if learner != 0 || len(voters) != want {
			m.t.Errorf("a range has voters %v and learner %d, want %d voters", voters, learner, want)
		}
		for _, n := range voters {
			count[n]++
		}
	}
	if len(live) < replicas {
		return
	}
	leads := m.status()
	for _, a := range live {
		for _, b := range live {
			if count[a] > count[b]+1 {
				m.t.Errorf("node %d has %d replicas, and node %d has %d", a, count[a], b, count[b])
			}
			if len(live) == replicas && leads[a].Leads > leads[b].Leads+1 {
				m.t.Errorf("node %d leads %d ranges, and node %d leads %d", a, leads[a].Leads, b, leads[b].Leads)
			}
		}
	}
}

func TestRangesGetReplicasOnWorkingNodes(t *testing.T) {
	for seed := range int64(200) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			m := &model{t: t, rnd: rand.New(rand.NewSource(seed)), nodes: map[int32]NodeStatus{1: {Live: true}}}
			for range 1 + m.rnd.Intn(30) {
				m.ranges = append(m.ranges, &modelRange{leader: 1, RangeDescriptor: &pb.RangeDescriptor{
					Replicas: []*pb.ReplicaDescriptor{{NodeId: 1}}}})
			}
			for range 8 {
				if live := m.live(); len(live) > replicas && m.rnd.Intn(3) == 0 {
					m.kill(live[m.rnd.Intn(len(live))])
				} else {
					m.nodes[int32(len(m.nodes)+1)] = NodeStatus{Live: true}
				}
				if m.rnd.Intn(2) == 0 { // the next thing happens before all is settled
					m.work(1 + m.rnd.Intn(3*len(m.ranges)))
					continue
				}
				m.settle()
				m.checkBalance()
			}
			m.settle()
			m.checkBalance()
			if len(m.live()) < replicas {
				return
			}
			// Now that all have failed but two, nothing can be done any more. What must not
			// happen is that the ranges give up a replica on a node that may come back.
			for _, node := range m.live()[replicas:] {
				m.kill(node)
				m.settle()
			}
			m.kill(m.live()[0])
			m.settle()
			for _, r := range m.ranges {
				if voters, _ := membersOf(r.RangeDescriptor); len(voters) != replicas {
					t.Errorf("a range has voters %v", voters)
				}
			}
		})
	}
}

// At any time at most one node has its turn, and all have one now and then.
func TestTurns(t *testing.T) {
	var managers []*Manager
	nodes := map[int32]NodeStatus{5: {Dead: true}}
	for id := range int32(4) {
		managers = append(managers, New(Config{Store: kvserver.NewStore(kvserver.StoreConfig{NodeID: id + 1})}))
		nodes[id+1] = NodeStatus{Live: true}
	}
	turns := make(map[int32]int)
	last, lastNode := time.Time{}, int32(0)
	for now := time.Now(); len(turns) < 4 || turns[1] < 10; now = now.Add(70 * time.Millisecond) {
		for _, m := range managers {
			if !m.takeTurn(now, nodes) {
				continue
			}
			node := m.Store.NodeID
			if now.Sub(last) < m.Turn/2 {
				t.Fatalf("node %d has its turn %v after node %d", node, now.Sub(last), lastNode)
			}
			turns[node]++
			last, lastNode = now, node
		}
	}
	for node, n := range turns {
		if n < 9 {
			t.Errorf("node %d had %d turns while node 1 had 10", node, n)
		}
	}
}
