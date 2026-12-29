package kvserver_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/kv/kvtest"
	"github.com/duchm1606/ducklingdb/internal/kv/placement"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/raft"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
)

// ask sends a batch for one range to a node's store, as a router would.
func ask(t *testing.T, n *kvtest.Node, rangeID int64, reqs ...*pb.RequestUnion) *pb.BatchResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := n.Store.Send(ctx, &pb.BatchRequest{Header: &pb.Header{RangeId: rangeID}, Requests: reqs})
	if err != nil {
		t.Fatalf("range %d on node %d: %v", rangeID, n.ID, err)
	}
	return resp
}

func TestSplitDividesTheKeys(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3})
	r := leaderOf(c)
	mustPut(t, r, "a", "1")
	mustPut(t, r, "m", "2")
	c.Split("m", 2)

	left, right := leaderOfRange(c, 1), leaderOfRange(c, 2)
	wantGet(t, left, "a", "1")
	wantGet(t, right, "m", "2")
	mustPut(t, left, "b", "3")
	mustPut(t, right, "n", "4")
	waitSameState(t, c)

	// A node sends those who ask for the wrong range to the right one.
	for _, tc := range []struct {
		name    string
		rangeID int64
		reqs    []*pb.RequestUnion
	}{
		{"a key of the new range", 1, []*pb.RequestUnion{get("m")}},
		{"a key of the old range", 2, []*pb.RequestUnion{put("a", "wrong")}},
		{"keys of both", 1, []*pb.RequestUnion{put("a", "wrong"), get("m")}},
		{"an unknown range", 7, []*pb.RequestUnion{get("a"), get("m")}},
	} {
		n := left.node
		if tc.rangeID == 2 {
			n = right.node
		}
		resp := ask(t, n, tc.rangeID, tc.reqs...)
		if resp.Misrouted == nil {
			t.Errorf("%s: got %v, want to be told that this is the wrong range", tc.name, resp)
			continue
		}
		for _, req := range tc.reqs {
			key, known := req.Span(nil).Start, false
			for _, desc := range resp.Misrouted.Ranges {
				known = known || desc.Span().Contains(key)
			}
			if !known {
				t.Errorf("%s: the answer does not say who has %q", tc.name, key)
			}
		}
	}
	wantGet(t, left, "a", "1")

	// A scan ends where the range does, and says where to go on.
	resp := ask(t, left.node, 1, scan("a", "z"))
	if got := resp.Responses[0].GetScan(); len(got.Rows) != 2 || string(got.ResumeKey) != "m" {
		t.Errorf("scan returned %d rows and goes on at %q, want 2 and m", len(got.Rows), got.ResumeKey)
	}

	// All of this is on disk.
	for _, n := range c.Nodes() {
		c.Restart(n.ID)
	}
	wantGet(t, leaderOfRange(c, 1), "b", "3")
	wantGet(t, leaderOfRange(c, 2), "n", "4")
}

func TestImpossibleSplitsAreRefused(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{})
	c.Split("m", 2)
	for _, tc := range []struct {
		rangeID int64
		key     string
	}{{1, "z"}, {1, ""}, {1, keys.LastRangeID}, {2, "m"}, {2, "a"}} {
		r := leaderOfRange(c, tc.rangeID)
		if err := r.Split(context.Background(), []byte(tc.key), 3); err == nil {
			t.Errorf("range %d was split at %q", tc.rangeID, tc.key)
		}
	}
}

// The new range has never served anything. It still has to know that its keys have been
// read before it existed, even if that was on a node with a clock far ahead of its own.
func TestNewRangeWritesAboveReadsOfTheOldOne(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3})
	old := leaderOf(c)
	before := old.clock.Now()
	readAt := hlc.Timestamp{WallTime: time.Now().Add(time.Hour).UnixNano()}
	resp, err := old.Send(context.Background(), &pb.BatchRequest{
		Header: &pb.Header{Timestamp: pb.FromHLC(readAt)}, Requests: []*pb.RequestUnion{get("x")}})
	if err != nil || resp.Error != nil {
		t.Fatalf("read: %v, %v", err, resp.GetError())
	}
	c.Split("m", 2)
	c.Partition(old.node.ID) // someone else has to lead

	resp, err = leaderOfRange(c, 2).Send(context.Background(), &pb.BatchRequest{
		Header: &pb.Header{Timestamp: pb.FromHLC(before)}, Requests: []*pb.RequestUnion{put("x", "v")}})
	if err != nil || resp.Error != nil {
		t.Fatalf("write: %v, %v", err, resp.GetError())
	}
	if at := pb.ToHLC(resp.WriteTimestamp); !readAt.Less(at) {
		t.Errorf("the new range wrote at %v, although the key had been read at %v", at, readAt)
	}
}

// A request that began before the split still speaks for all the keys. If the new range
// could go to work before it has finished, that might write below what it has read.
func TestSplitWaitsForRequestsThatHaveBegun(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3})
	r := leaderOf(c)
	mustPut(t, r, "a", "v")
	// The leader hears about its log, but not that it still leads. So nothing can be read.
	c.Filter(func(_, to int32, m *pb.RaftMessage) bool {
		return raft.MessageType(m.Type) != raft.MsgHeartbeatResp || to != r.node.ID
	})
	defer c.Filter(nil)
	read := make(chan error, 1)
	go func() {
		_, err := r.Send(context.Background(), &pb.BatchRequest{Requests: []*pb.RequestUnion{get("x")}})
		read <- err
	}()
	time.Sleep(20 * time.Millisecond)
	split := make(chan error, 1)
	go func() { split <- r.Split(context.Background(), []byte("m"), 2) }()
	time.Sleep(50 * time.Millisecond)
	select {
	case err := <-read:
		t.Fatalf("precondition: the read has ended with %v", err)
	default:
	}
	if len(r.Descriptor().EndKey) != 0 {
		t.Error("the range was split while a read was under way")
	}
	c.Filter(nil)
	if err := errors.Join(<-read, <-split); err != nil {
		t.Error(err)
	}
}

// Requests keep coming while ranges are split under them. Each must take effect once, in
// one of the ranges, or be sent on.
func TestSplitsUnderLoad(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{Nodes: 3, Placement: &placement.Config{}}) // so that there is an index
	const writers, perWriter = 8, 150
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			for i := range perWriter {
				key := fmt.Sprintf("%c/%03d", 'a'+i*7%26, w*perWriter+i)
				for {
					n := c.Node(int32(i%3 + 1))
					resp, err := n.Batch(context.Background(), &pb.BatchRequest{Requests: []*pb.RequestUnion{put(key, key)}})
					if err == nil && resp.Error == nil {
						break
					}
				}
			}
		})
	}
	for i, key := range strings.Split("n g t d j q w b f l p s u y", " ") {
		c.Split(key, int64(i+2))
	}
	wg.Wait()
	waitSameState(t, c)

	seen := 0
	for id := range int64(15) {
		r := leaderOfRange(c, id+1)
		span := r.Descriptor().Span()
		resp, err := send(t, r, scan(string(max(string(span.Start), "\x01")), string(span.End)))
		if err != nil || resp.Error != nil {
			t.Fatalf("scan: %v, %v", err, resp.GetError())
		}
		for _, row := range resp.Responses[0].GetScan().Rows {
			if string(row.Key) != string(row.Value.RawBytes) {
				t.Errorf("%q has the value %q", row.Key, row.Value.RawBytes)
			}
			seen++
		}
	}
	if seen != writers*perWriter {
		t.Errorf("the ranges have %d keys, want %d", seen, writers*perWriter)
	}
}

func TestSplitKeyHalvesTheRange(t *testing.T) {
	c := kvtest.New(t, kvtest.Options{})
	r := leaderOf(c)
	mustPut(t, r, "a", strings.Repeat("v", 1000)) // one key as large as many others
	for i := range 100 {
		mustPut(t, r, fmt.Sprintf("b/%02d", i), strings.Repeat("v", 20))
	}
	for i := range 20 {
		mustPut(t, r, "c", fmt.Sprint(i)) // many versions of a key belong together
	}
	if key, err := r.SplitKey(1 << 20); err != nil || key != nil {
		t.Errorf("a small range is to be split at %q, %v", key, err)
	}
	key, err := r.SplitKey(1 << 10)
	if err != nil || key == nil {
		t.Fatalf("a large range is not to be split: %v", err)
	}
	if err := r.Split(context.Background(), key, 2); err != nil {
		t.Fatal(err)
	}
	size := func(rangeID int64) (n int64) {
		for limit := int64(1); ; limit += 10 { // the smallest limit that leaves it alone
			if key, err := leaderOfRange(c, rangeID).SplitKey(limit); err != nil {
				t.Fatal(err)
			} else if key == nil {
				return limit
			}
		}
	}
	if l, r := size(1), size(2); l < r*2/3 || r < l*2/3 {
		t.Errorf("a split at %q leaves %d and %d bytes", key, l, r)
	}
	if key, err := leaderOfRange(c, 1).SplitKey(1); err != nil || string(key) <= "a" {
		t.Errorf("SplitKey = %q, %v; want one after the first key", key, err)
	}
	c.Split("c", 3)
	if key, err := leaderOfRange(c, 3).SplitKey(1); err != nil || key != nil {
		t.Errorf("a range with a single key is to be split at %q, %v", key, err)
	}
}
