package placement_test

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/kv/kvtest"
	"github.com/duchm1606/ducklingdb/internal/kv/placement"
	"github.com/duchm1606/ducklingdb/internal/kv/txncoord"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"google.golang.org/protobuf/proto"
)

// readIndex returns the descriptors in the index, in the order of their keys.
func readIndex(c *kvtest.Cluster) (index []*pb.RangeDescriptor, _ error) {
	all := keys.RangeIndexAfter(nil)
	err := c.Node(1).DB.Run(context.Background(), pb.Isolation_SERIALIZABLE, func(ctx context.Context, txn *txncoord.Txn) error {
		rows, err := txn.Scan(ctx, all.Start, all.End, 0)
		if err != nil {
			return err
		}
		index = make([]*pb.RangeDescriptor, len(rows))
		for i, row := range rows {
			index[i] = &pb.RangeDescriptor{}
			if err := proto.Unmarshal(row.Value.RawBytes, index[i]); err != nil {
				return err
			}
		}
		return nil
	})
	return index, err
}

// checkIndex waits until the index has exactly the ranges that exist, and returns them.
// They have to follow on each other without a gap.
func checkIndex(t *testing.T, c *kvtest.Cluster) []*pb.RangeDescriptor {
	t.Helper()
	var index []*pb.RangeDescriptor
	kvtest.Eventually(t, "the index of ranges", func() (err error) {
		if index, err = readIndex(c); err != nil {
			return err
		}
		var end []byte
		for i, desc := range index {
			if !bytes.Equal(desc.StartKey, end) || i > 0 && len(end) == 0 {
				return fmt.Errorf("range %d begins at %q, and the one before ends at %q", desc.RangeId, desc.StartKey, end)
			}
			end = desc.EndKey
			if have := c.Node(1).Store.Replica(desc.RangeId); have == nil || !proto.Equal(have.Descriptor(), desc) {
				return fmt.Errorf("the index has %v, and the node does not agree", desc)
			}
		}
		if n := len(c.Node(1).Store.Replicas()); len(end) != 0 || len(index) != n {
			return fmt.Errorf("the index has %d ranges up to %q, and there are %d", len(index), end, n)
		}
		return nil
	})
	return index
}

// Nodes can be late with what they enter. At no time may the index lose track of a key, or
// go back to what was before.
func TestIndexIsNeverWrong(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{})
	m := placement.New(placement.Config{Store: c.Node(1).Store, DB: c.Node(1).DB})
	whole := &pb.RangeDescriptor{RangeId: 1, Generation: 1}
	left := &pb.RangeDescriptor{RangeId: 1, Generation: 2, EndKey: []byte("m")}
	right := &pb.RangeDescriptor{RangeId: 2, Generation: 2, StartKey: []byte("m")}
	for _, step := range []struct {
		name  string
		enter *pb.RangeDescriptor
		done  bool
		want  []*pb.RangeDescriptor
	}{
		{"the first range", whole, true, []*pb.RangeDescriptor{whole}},
		{"the new range before the old one", right, false, []*pb.RangeDescriptor{whole}},
		{"what the split has left", left, true, []*pb.RangeDescriptor{left, whole}},
		{"the new range", right, true, []*pb.RangeDescriptor{left, right}},
		{"the range before the split", whole, true, []*pb.RangeDescriptor{left, right}},
	} {
		done, err := m.Publish(context.Background(), step.enter)
		if err != nil {
			t.Fatal(err)
		}
		got, err := readIndex(c)
		if err != nil {
			t.Fatal(err)
		}
		if done != step.done || !slices.EqualFunc(got, step.want, func(a, b *pb.RangeDescriptor) bool { return proto.Equal(a, b) }) {
			t.Errorf("%s: done is %v, and the index has %v; want %v and %v", step.name, done, got, step.done, step.want)
		}
	}
}

func fill(t *testing.T, c *kvtest.Cluster, prefix string, count, size int) {
	t.Helper()
	for i := range count {
		if err := c.Node(1).DB.Run(context.Background(), pb.Isolation_SERIALIZABLE, func(ctx context.Context, txn *txncoord.Txn) error {
			return txn.Put(ctx, fmt.Appendf(nil, "%s/%05d", prefix, i), bytes.Repeat([]byte("v"), size))
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestLargeRangesAreSplitAndIndexed(t *testing.T) {
	const maxBytes = 16 << 10
	c := kvtest.New(t, kvtest.Options{Nodes: 3, Placement: &placement.Config{MaxRangeBytes: maxBytes}})
	if got := checkIndex(t, c); len(got) != 1 {
		t.Fatalf("there are %d ranges at the start", len(got))
	}
	fill(t, c, "a", 200, 1<<10) // so at least 12 ranges are needed
	fill(t, c, "b", 50, 10)     // and these add little
	kvtest.Eventually(t, "splits", func() error {
		for _, r := range c.Node(1).Store.Replicas() {
			// It may grow by a quarter before anyone looks at it again.
			if key, err := r.SplitKey(maxBytes * 5 / 4); err != nil || key != nil {
				return fmt.Errorf("range %d is too large (%v)", r.Descriptor().RangeId, err)
			}
		}
		return nil
	})
	index := checkIndex(t, c)
	if len(index) < 12 || len(index) > 40 {
		t.Errorf("there are %d ranges, want between 12 and 40", len(index))
	}
	seen := map[int64]bool{}
	for _, desc := range index {
		if seen[desc.RangeId] {
			t.Errorf("there are two ranges %d", desc.RangeId)
		}
		seen[desc.RangeId] = true
	}

	// Whoever knows nothing finds every key by way of the index.
	for _, n := range c.Nodes() {
		n = c.Restart(n.ID)
		if err := n.DB.Run(context.Background(), pb.Isolation_SERIALIZABLE, func(ctx context.Context, txn *txncoord.Txn) error {
			rows, err := txn.Scan(ctx, []byte("a"), []byte("c"), 0)
			if len(rows) != 250 {
				t.Errorf("node %d finds %d rows, want 250", n.ID, len(rows))
			}
			return err
		}); err != nil {
			t.Error(err)
		}
	}
}

// Whatever happened while nobody was looking after the ranges, or while two nodes did,
// the index gets to agree with what there is.
func TestIndexCatchesUp(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3, Placement: &placement.Config{}})
	checkIndex(t, c)
	for i, key := range strings.Split("n g t d", " ") {
		c.Split(key, int64(i+100))
		if i%2 == 0 {
			c.MoveLeader(int64(i+100), 0)
		}
		leader, _ := c.Leader(1)
		c.Partition(leader.ID) // it goes on to believe that it leads, for a moment
		c.Leader(1)
		c.Heal(leader.ID)
	}
	time.Sleep(100 * time.Millisecond)
	if got := checkIndex(t, c); len(got) != 5 {
		t.Errorf("there are %d ranges in the index, want 5", len(got))
	}
}
