package placement

import (
	"cmp"
	"maps"
	"slices"

	pb "github.com/duchm1606/ducklingdb/internal/proto"
)

// replicas is how many copies of each range there should be. That many voters go on
// without interruption when one of them fails.
const replicas = 3

// NodeStatus is what is known about a node of the cluster.
type NodeStatus struct {
	Live  bool // it has been heard from just now
	Dead  bool // it has been gone for so long that it is not expected to come back
	Leads int  // how many ranges it leads
}

// step is what to do next for a range.
type step struct {
	action action
	node   int32
}

type action int

const (
	nothing  action = iota
	add             // give it a learner on the node
	promote         // make the learner on the node a voter
	remove          // take away the replica on the node
	transfer        // have the node lead it
)

// view is the state of the cluster as seen by a node that has to decide something.
type view struct {
	self  int32
	nodes map[int32]NodeStatus
	// ranges returns the descriptors of all ranges. They are only read if it takes them.
	ranges func() ([]*pb.RangeDescriptor, error)

	replicas map[int32]int // by node; see load
	settled  bool          // no range is in the course of getting other members
}

// load counts the replicas that each node has.
func (v *view) load() error {
	if v.replicas != nil {
		return nil
	}
	all, err := v.ranges()
	if err != nil {
		return err
	}
	v.replicas, v.settled = make(map[int32]int), true
	for _, desc := range all {
		voters, learner := membersOf(desc)
		v.settled = v.settled && len(voters) == replicas && learner == 0
		for _, m := range desc.Replicas {
			v.replicas[m.NodeId]++
		}
	}
	return nil
}

// membersOf returns the nodes that have a replica. There is at most one learner.
func membersOf(desc *pb.RangeDescriptor) (voters []int32, learner int32) {
	for _, m := range desc.Replicas {
		if m.Learner {
			learner = m.NodeId
		} else {
			voters = append(voters, m.NodeId)
		}
	}
	return voters, learner
}

// repair returns the next step on the way to the right number of replicas, all on nodes
// that work. A replica on a dead node is only given up when there is one to replace it.
func (v *view) repair(desc *pb.RangeDescriptor) (step, error) {
	voters, learner := membersOf(desc)
	if learner != 0 {
		if v.nodes[learner].Dead {
			return step{remove, learner}, nil
		}
		return step{promote, learner}, nil
	}
	if len(voters) > replicas {
		return v.giveUpOne(voters)
	}
	anyDead := slices.ContainsFunc(voters, func(n int32) bool { return v.nodes[n].Dead })
	if len(voters) == replicas && !anyDead {
		return step{}, nil
	}
	// Two voters are worse off than one, as both have to work. So do not go there unless a
	// third can follow.
	free, needed := v.free(desc), 1
	if len(voters) < replicas && len(voters)%2 == 1 {
		needed = 2
	}
	if len(free) < needed {
		return step{}, nil
	}
	if err := v.load(); err != nil {
		return step{}, err
	}
	to := v.leastLoaded(free)
	v.replicas[to]++
	return step{add, to}, nil
}

// free returns the live nodes that have no replica of the range.
func (v *view) free(desc *pb.RangeDescriptor) (out []int32) {
	for _, node := range slices.Sorted(maps.Keys(v.nodes)) {
		if v.nodes[node].Live && desc.Replica(node) == nil {
			out = append(out, node)
		}
	}
	return out
}

func (v *view) leastLoaded(nodes []int32) int32 {
	return slices.MinFunc(nodes, func(a, b int32) int { return cmp.Compare(v.replicas[a], v.replicas[b]) })
}

// mostLoaded returns the voter with the most replicas. It is this node, which is one of
// them, only if there is no other with as many.
func (v *view) mostLoaded(voters []int32) int32 {
	most := v.self
	for _, node := range voters {
		if node != v.self && v.replicas[node] >= v.replicas[most] {
			most = node
		}
	}
	return most
}

// giveUpOne removes a surplus voter: one that is not there, or else one from the node that
// has the most to do. If that is this node, another has to take over first.
func (v *view) giveUpOne(voters []int32) (step, error) {
	for _, absent := range []func(NodeStatus) bool{
		func(n NodeStatus) bool { return n.Dead },
		func(n NodeStatus) bool { return !n.Live },
	} {
		if i := slices.IndexFunc(voters, func(n int32) bool { return n != v.self && absent(v.nodes[n]) }); i >= 0 {
			return step{remove, voters[i]}, nil
		}
	}
	if err := v.load(); err != nil {
		return step{}, err
	}
	from := v.mostLoaded(voters)
	if from == v.self {
		return step{transfer, v.fewestLeads(voters)}, nil
	}
	return step{remove, from}, nil
}

// fewestLeads returns the one of nodes, other than this, that leads the fewest ranges.
func (v *view) fewestLeads(nodes []int32) int32 {
	others := slices.DeleteFunc(slices.Clone(nodes), func(n int32) bool { return n == v.self })
	return slices.MinFunc(others, func(a, b int32) int { return cmp.Compare(v.nodes[a].Leads, v.nodes[b].Leads) })
}

// rebalance returns a step that brings the cluster closer to an even distribution of
// replicas and of leaders. The range must not be in need of repair.
//
// It keeps account of what it has decided. So it can be called for one range after the
// other, provided that nobody else does the same at that time.
func (v *view) rebalance(desc *pb.RangeDescriptor) (step, error) {
	voters, _ := membersOf(desc)
	if slices.ContainsFunc(voters, func(n int32) bool { return !v.nodes[n].Live }) {
		return step{}, nil
	}
	if err := v.load(); err != nil || !v.settled {
		return step{}, err
	}
	if free := v.free(desc); len(free) > 0 {
		from, to := v.mostLoaded(voters), v.leastLoaded(free)
		if v.replicas[from] >= v.replicas[to]+2 {
			v.replicas[from]--
			v.replicas[to]++
			return step{add, to}, nil // and then giveUpOne finds that there is one too many
		}
	}
	self, to := v.nodes[v.self], v.fewestLeads(voters)
	if other := v.nodes[to]; self.Leads >= other.Leads+2 {
		self.Leads--
		other.Leads++
		v.nodes[v.self], v.nodes[to] = self, other
		return step{transfer, to}, nil
	}
	return step{}, nil
}
