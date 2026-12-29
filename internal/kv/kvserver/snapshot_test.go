package kvserver_test

import (
	"bytes"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/duchm1606/ducklingdb/internal/kv/kvserver"
	"github.com/duchm1606/ducklingdb/internal/kv/kvtest"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/raft"
)

const logRetention = 4 << 10

// fill writes so much with a common prefix that the log does not keep all of it.
func fill(t *testing.T, r leader, prefix string) {
	t.Helper()
	for i := range 20 {
		mustPut(t, r, fmt.Sprintf("%s/%02d", prefix, i), string(bytes.Repeat([]byte("v"), logRetention/8)))
	}
}

// raftBytes returns how much a node stores for its part in a group.
func raftBytes(t *testing.T, n *kvtest.Node, rangeID int64) (size int) {
	t.Helper()
	it, err := n.Engine.NewIterator()
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	prefix := kvserver.RaftPrefix(rangeID)
	for ok := it.Seek(prefix); ok && bytes.HasPrefix(it.Key(), prefix); ok = it.Next() {
		size += len(it.Key()) + len(it.Value())
	}
	return size
}

// While a member is away the others throw away what it has missed, as it may never come
// back. When it does, it gets the state instead, and takes part like before.
func TestMemberThatHasMissedTooMuchGetsASnapshot(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3, LogRetention: logRetention})
	n, _ := c.Leader(1)
	away := n.ID%3 + 1
	r := leaderOf(c)
	txn := begin(r, 1)
	mustSendTxn(t, r, txn, put("gone", "v"))
	waitSameState(t, c)

	c.Partition(away)
	r = leaderOf(c)
	mustSendTxn(t, r, begin(r, 2), resolve(txn, pb.TxnStatus_ABORTED, nil, "gone")) // so there is less in the engine
	for i := range 5 {
		fill(t, r, fmt.Sprint("missed", i))
	}
	if size := raftBytes(t, r.node, 1); size > 4*logRetention {
		t.Errorf("the leader keeps %d bytes of log for a member that is away, want about %d", size, 2*logRetention)
	}

	c.Heal(away)
	waitSameState(t, c)
	if c.Node(away).Snapshots.Load() == 0 {
		t.Error("the member has caught up without a snapshot, so this has not tested anything")
	}

	// Without the third, it now takes the one that was away to commit anything.
	c.Partition(6 - away - leaderOf(c).node.ID)
	mustPut(t, leaderOf(c), "after", "v")
	waitStored(t, c.Node(away), "after", "v")

	// What came with the snapshot is all it has after a restart.
	c.Heal(1)
	c.Heal(2)
	c.Heal(3)
	c.Restart(away)
	waitSameState(t, c)
}

// A snapshot that got lost, or was cut short, is sent again.
func TestLostSnapshotIsSentAgain(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3, LogRetention: logRetention})
	n, _ := c.Leader(1)
	away := n.ID%3 + 1
	c.Partition(away)
	fill(t, leaderOf(c), "missed")
	var lost atomic.Int32
	c.Filter(func(_, to int32, m *pb.RaftMessage) bool {
		return raft.MessageType(m.Type) != raft.MsgSnap || lost.Add(1) > 2
	})
	c.Heal(away)
	waitSameState(t, c)
	if lost.Load() < 3 {
		t.Errorf("%d snapshots were sent, want another after two got lost", lost.Load())
	}
}

// The state of a new range can arrive before its member knows of the split. It has to wait
// for that, as the old range still has the keys, and would create the new one again.
func TestNewRangeIsNotInstalledOverTheOldOne(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3, LogRetention: logRetention})
	r := leaderOf(c)
	mustPut(t, r, "x", "old")
	away := r.node.ID%3 + 1
	waitStored(t, c.Node(away), "x", "old")
	c.Partition(away)
	c.Split("m", 2)
	fill(t, leaderOfRange(c, 2), "x")
	mustPut(t, leaderOfRange(c, 2), "x", "new")

	var offered atomic.Int32
	c.Filter(func(_, to int32, m *pb.RaftMessage) bool {
		if to == away && m.RangeId == 2 && raft.MessageType(m.Type) == raft.MsgSnap {
			offered.Add(1)
		}
		return to != away || m.RangeId == 2
	})
	c.Heal(away)
	kvtest.Eventually(t, "two attempts to send the new range", func() error {
		if n := offered.Load(); n < 2 {
			return fmt.Errorf("there were %d", n)
		}
		return nil
	})
	if r := c.Node(away).Store.Replica(2); r != nil {
		t.Errorf("node %d has range 2 while its range 1 still has all keys", away)
	}
	c.Filter(nil)
	waitSameState(t, c)
	waitStored(t, c.Node(away), "x", "new")
}

// A member can miss that the range was split. How it finds out depends on what the logs
// still have: the split itself, or only what came after it. In any case it must end up
// with both ranges, and neither may be created twice or with the keys of the other.
func TestMemberThatHasMissedASplit(t *testing.T) {
	for _, tc := range []struct {
		name        string
		left, right bool // where so much is written that the log does not keep it
	}{
		{name: "both logs have everything"},
		{name: "the left one is cut", left: true},
		{name: "the right one is cut", right: true},
		{name: "both are cut", left: true, right: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := kvtest.New(t, kvtest.Options{Nodes: 3, LogRetention: logRetention})
			r := leaderOf(c)
			mustPut(t, r, "a", "v")
			mustPut(t, r, "x", "v")
			away := r.node.ID%3 + 1
			waitStored(t, c.Node(away), "x", "v")

			c.Partition(away)
			c.Split("m", 2)
			mustPut(t, leaderOfRange(c, 1), "b", "v")
			mustPut(t, leaderOfRange(c, 2), "y", "v")
			if tc.left {
				fill(t, leaderOfRange(c, 1), "l")
			}
			if tc.right {
				fill(t, leaderOfRange(c, 2), "r")
			}
			c.Heal(away)
			waitSameState(t, c)
			for id, want := range map[int64]string{1: "m", 2: ""} {
				kvtest.Eventually(t, "the range on the member that was away", func() error {
					r := c.Node(away).Store.Replica(id)
					if r == nil {
						return fmt.Errorf("it does not have range %d", id)
					}
					if end := string(r.Descriptor().EndKey); end != want {
						return fmt.Errorf("range %d ends at %q, want %q", id, end, want)
					}
					return nil
				})
			}
			if got := c.Node(away).Snapshots.Load() > 0; got != (tc.left || tc.right) {
				t.Errorf("got a snapshot: %v, want %v", got, !got)
			}
		})
	}
}
