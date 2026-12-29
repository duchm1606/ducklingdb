package router

import (
	"bytes"
	"slices"
	"sort"
	"sync"

	pb "github.com/duchm1606/ducklingdb/internal/proto"
)

// cache remembers descriptors of ranges, and which nodes lead them. Anything in it may be
// out of date. Whoever is asked on the basis of it will say so.
type cache struct {
	mu     sync.Mutex
	routes []*route // sorted by start key; they do not overlap
}

type route struct {
	desc   *pb.RangeDescriptor
	leader int32 // 0 if unknown
	misses int   // how many nodes in a row could not help
}

// find returns the range that holds key, or nil if it is not known.
func (c *cache) find(key []byte) *pb.RangeDescriptor {
	c.mu.Lock()
	defer c.mu.Unlock()
	i := sort.Search(len(c.routes), func(i int) bool { return bytes.Compare(c.routes[i].desc.StartKey, key) > 0 }) - 1
	if i < 0 || !c.routes[i].desc.Span().Contains(key) {
		return nil
	}
	return c.routes[i].desc
}

// add remembers a descriptor, unless a newer one is known for any of its keys.
func (c *cache) add(desc *pb.RangeDescriptor) {
	c.mu.Lock()
	defer c.mu.Unlock()
	added := &route{desc: desc}
	for _, r := range c.routes {
		if r.desc.Span().Overlaps(desc.Span()) {
			if r.desc.Generation >= desc.Generation {
				return
			}
			if r.desc.RangeId == desc.RangeId {
				added.leader = r.leader
			}
		}
	}
	c.routes = slices.DeleteFunc(c.routes, func(r *route) bool { return r.desc.Span().Overlaps(desc.Span()) })
	c.routes = append(c.routes, added)
	slices.SortFunc(c.routes, func(a, b *route) int { return bytes.Compare(a.desc.StartKey, b.desc.StartKey) })
}

func (c *cache) route(desc *pb.RangeDescriptor) *route {
	for _, r := range c.routes {
		if r.desc == desc {
			return r
		}
	}
	return nil // it has been replaced
}

// node returns the one to ask next about the range: its leader, if that is known, and
// otherwise one member after the other, beginning with preferred.
func (c *cache) node(desc *pb.RangeDescriptor, preferred int32) int32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	misses := 0
	if r := c.route(desc); r != nil {
		if r.leader != 0 {
			return r.leader
		}
		misses = r.misses
	}
	first := slices.IndexFunc(desc.Replicas, func(m *pb.ReplicaDescriptor) bool { return m.NodeId == preferred })
	return desc.Replicas[(max(first, 0)+misses)%len(desc.Replicas)].NodeId
}

func (c *cache) leads(desc *pb.RangeDescriptor, node int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if r := c.route(desc); r != nil {
		r.leader, r.misses = node, 0
	}
}

// miss records that the node returned by node could not help. When that is so for all
// members, the range is forgotten: they may have been replaced by others.
func (c *cache) miss(desc *pb.RangeDescriptor) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.route(desc)
	if r == nil {
		return
	}
	r.leader = 0
	if r.misses++; r.misses >= 2*len(desc.Replicas) {
		c.routes = slices.DeleteFunc(c.routes, func(o *route) bool { return o == r })
	}
}
