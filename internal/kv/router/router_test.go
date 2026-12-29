package router

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
	"google.golang.org/protobuf/proto"
)

// fakeCluster has three nodes, and ranges that are led by one of them. Its data is a map.
type fakeCluster struct {
	mu      sync.Mutex
	ranges  []*pb.RangeDescriptor // in the order of their keys
	leaders map[int64]int32       // by range ID; 0 if there is none
	data    map[string]string
	nextID  int64
	down    int32 // a node that does not answer

	sent []*pb.BatchRequest // all that have been executed
	// answer may take the place of executing a batch.
	answer func(node int32, req *pb.BatchRequest) (*pb.BatchResponse, error)
}

func newFakeCluster(splits ...string) *fakeCluster {
	first := &pb.RangeDescriptor{RangeId: 1, Generation: 1}
	for node := range int32(3) {
		first.Replicas = append(first.Replicas, &pb.ReplicaDescriptor{NodeId: node + 1, ReplicaId: uint64(node + 1)})
	}
	c := &fakeCluster{ranges: []*pb.RangeDescriptor{first}, leaders: map[int64]int32{1: 1}, data: make(map[string]string), nextID: 2}
	for _, key := range splits {
		c.split(key)
	}
	c.publish()
	return c
}

func (c *fakeCluster) split(key string) {
	for i, desc := range c.ranges {
		if !desc.Span().Contains([]byte(key)) || string(desc.StartKey) == key {
			continue
		}
		left, right := proto.CloneOf(desc), proto.CloneOf(desc)
		left.Generation++
		right.Generation++
		right.RangeId = c.nextID
		c.nextID++
		left.EndKey, right.StartKey = []byte(key), []byte(key)
		c.leaders[right.RangeId] = int32(right.RangeId%3) + 1
		c.ranges = slices.Replace(c.ranges, i, i+1, left, right)
		return
	}
}

// publish brings the index up to date.
func (c *fakeCluster) publish() {
	for _, desc := range c.ranges {
		data, _ := proto.Marshal(desc)
		c.data[string(keys.RangeIndex(desc.EndKey))] = string(data)
	}
}

func (c *fakeCluster) Self() int32 { return 1 }

func (c *fakeCluster) FirstRange() *pb.RangeDescriptor {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ranges[0]
}

func (c *fakeCluster) Send(_ context.Context, node int32, req *pb.BatchRequest) (*pb.BatchResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if node == c.down {
		return nil, errors.New("connection refused")
	}
	var desc *pb.RangeDescriptor
	for _, r := range c.ranges {
		if r.RangeId == req.Header.RangeId {
			desc = r
		}
	}
	holds := func(ru *pb.RequestUnion) bool {
		span := ru.Span(req.Header.Txn)
		return ru.GetScan() != nil && desc.Span().Contains(span.Start) || desc.Span().Covers(span)
	}
	if leader := c.leaders[desc.RangeId]; leader != node {
		return &pb.BatchResponse{Misrouted: &pb.Misrouted{LeaderNodeId: leader, Ranges: []*pb.RangeDescriptor{desc}}}, nil
	}
	if !slices.ContainsFunc(req.Requests, func(ru *pb.RequestUnion) bool { return !holds(ru) }) {
		if c.answer != nil {
			if resp, err := c.answer(node, req); resp != nil || err != nil {
				return resp, err
			}
		}
		return c.execute(desc, req), nil
	}
	return &pb.BatchResponse{Misrouted: &pb.Misrouted{LeaderNodeId: node, Ranges: []*pb.RangeDescriptor{desc}}}, nil
}

func (c *fakeCluster) execute(desc *pb.RangeDescriptor, req *pb.BatchRequest) *pb.BatchResponse {
	c.sent = append(c.sent, req)
	resp := &pb.BatchResponse{}
	for _, ru := range req.Requests {
		out := &pb.ResponseUnion{}
		switch v := ru.Value.(type) {
		case *pb.RequestUnion_Put:
			c.data[string(v.Put.Key)] = string(v.Put.Value.RawBytes)
			out.Value = &pb.ResponseUnion_Put{Put: &pb.PutResponse{}}
		case *pb.RequestUnion_Get:
			out.Value = &pb.ResponseUnion_Get{Get: &pb.GetResponse{Value: &pb.Value{RawBytes: []byte(c.data[string(v.Get.Key)])}}}
		case *pb.RequestUnion_Scan:
			span := ru.Span(nil)
			scan := &pb.ScanResponse{}
			if !desc.Span().Covers(span) {
				scan.ResumeKey = desc.EndKey
			}
			for key, value := range c.data {
				if in := span.Clip(desc.Span()); in.Contains([]byte(key)) {
					scan.Rows = append(scan.Rows, &pb.KeyValue{Key: []byte(key), Value: &pb.Value{RawBytes: []byte(value)}})
				}
			}
			slices.SortFunc(scan.Rows, func(a, b *pb.KeyValue) int { return bytes.Compare(a.Key, b.Key) })
			if n := v.Scan.MaxKeys; n > 0 && int64(len(scan.Rows)) > n {
				scan.Rows = scan.Rows[:n]
			}
			out.Value = &pb.ResponseUnion_Scan{Scan: scan}
		case *pb.RequestUnion_Refresh:
			out.Value = &pb.ResponseUnion_Refresh{Refresh: &pb.RefreshResponse{}}
		case *pb.RequestUnion_EndTxn:
			out.Value = &pb.ResponseUnion_EndTxn{EndTxn: &pb.EndTxnResponse{}}
		}
		resp.Responses = append(resp.Responses, out)
	}
	return resp
}

func put(key, value string) *pb.RequestUnion {
	return &pb.RequestUnion{Value: &pb.RequestUnion_Put{Put: &pb.PutRequest{Key: []byte(key), Value: &pb.Value{RawBytes: []byte(value)}}}}
}

func get(key string) *pb.RequestUnion {
	return &pb.RequestUnion{Value: &pb.RequestUnion_Get{Get: &pb.GetRequest{Key: []byte(key)}}}
}

func commit() *pb.RequestUnion {
	return &pb.RequestUnion{Value: &pb.RequestUnion_EndTxn{EndTxn: &pb.EndTxnRequest{Commit: true}}}
}

func batch(t *testing.T, r *Router, header *pb.Header, reqs ...*pb.RequestUnion) (*pb.BatchResponse, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return r.Batch(ctx, &pb.BatchRequest{Header: header, Requests: reqs})
}

// Ranges split and their leaders change all the time, the index is behind, and the router
// knows only what was. Still every request has to be executed once, where the key is, and
// in order with the others for the same key.
func TestRequestsFindTheirKeysWhateverTheRouterBelieves(t *testing.T) {
	c := newFakeCluster()
	r := New(c)
	want := make(map[string]string)
	randomKey := func() string { return fmt.Sprintf("%c%d", 'a'+rand.IntN(26), rand.IntN(4)) }
	for round := range 2000 {
		c.mu.Lock()
		switch rand.IntN(20) {
		case 0:
			if len(c.ranges) < 40 {
				c.split(randomKey())
			}
		case 1:
			c.publish()
		case 2, 3:
			c.leaders[c.ranges[rand.IntN(len(c.ranges))].RangeId] = rand.Int32N(3) + 1
		case 4:
			r = New(c) // which knows nothing
		}
		c.mu.Unlock()
		var reqs []*pb.RequestUnion
		var answers []string
		for i := range rand.IntN(6) + 1 {
			key := randomKey()
			if rand.IntN(2) == 0 {
				value := fmt.Sprintf("%d/%d", round, i)
				reqs, answers = append(reqs, put(key, value)), append(answers, "")
				want[key] = value
			} else {
				reqs, answers = append(reqs, get(key)), append(answers, want[key])
			}
		}
		if round%50 == 0 {
			c.mu.Lock()
			c.publish() // or a new router might have to wait
			c.mu.Unlock()
		}
		time.AfterFunc(10*time.Millisecond, func() { c.mu.Lock(); c.publish(); c.mu.Unlock() })
		resp, err := batch(t, r, nil, reqs...)
		if err != nil || resp.Error != nil {
			t.Fatalf("round %d: %v, %v", round, err, resp.GetError())
		}
		for i, req := range reqs {
			got := resp.Responses[i]
			if req.GetPut() != nil && got.GetPut() == nil || req.GetGet() != nil && string(got.GetGet().GetValue().GetRawBytes()) != answers[i] {
				t.Fatalf("round %d: %v got %v, want %q", round, req, got, answers[i])
			}
		}
	}
	if len(c.ranges) < 20 {
		t.Errorf("there are only %d ranges, so this was not much of a test", len(c.ranges))
	}
}

// The commit makes everything else take effect. So it has to come last, and not at all if
// something went wrong.
func TestCommitWaitsForEverythingElse(t *testing.T) {
	c := newFakeCluster("g", "p")
	header := &pb.Header{Txn: &pb.TxnMeta{Id: make([]byte, 16), Anchor: []byte("a")}}
	r := New(c)
	resp, err := batch(t, r, header, put("a", "1"), commit(), put("h", "2"), put("q", "3"))
	if err != nil || resp.Error != nil {
		t.Fatalf("%v, %v", err, resp.GetError())
	}
	last := c.sent[len(c.sent)-1]
	if len(last.Requests) != 2 || last.Requests[1].GetEndTxn() == nil {
		t.Errorf("the last to be sent was %v, want what is on the same range as the commit", last)
	}

	c.sent = nil
	c.answer = func(_ int32, req *pb.BatchRequest) (*pb.BatchResponse, error) {
		if string(req.Requests[0].Span(nil).Start) == "h" {
			return &pb.BatchResponse{Error: &pb.Error{Message: "no"}}, nil
		}
		return nil, nil
	}
	resp, err = batch(t, r, header, put("a", "4"), commit(), put("h", "5"), put("q", "6"))
	if err != nil || resp.GetError().GetMessage() != "no" {
		t.Fatalf("got %v, %v; want the error of one part", resp, err)
	}
	for i, executed := range []bool{false, false, false, true} {
		if got := resp.Responses[i].Value != nil; got != executed {
			t.Errorf("request %d was executed according to the response: %v, want %v", i, got, executed)
		}
	}
	if c.data["a"] != "1" {
		t.Error("the part with the commit was sent although another had failed")
	}
}

// What a transaction has read may have spread over several ranges since. Every bit of it
// has to be checked, by whoever has it.
func TestRefreshIsDividedAmongRanges(t *testing.T) {
	c := newFakeCluster("g", "p")
	r := New(c)
	refresh := &pb.RequestUnion{Value: &pb.RequestUnion_Refresh{Refresh: &pb.RefreshRequest{
		StartKey: []byte("b"), From: &pb.Timestamp{WallTime: 7}}}}
	batch(t, r, nil, get("b"), get("h")) // to have something in the cache
	c.split("k")
	c.publish()
	c.sent = nil
	resp, err := batch(t, r, nil, refresh, get("h"))
	if err != nil || resp.Error != nil || resp.Responses[0].GetRefresh() == nil || resp.Responses[1].GetGet() == nil {
		t.Fatalf("%v, %v", resp, err)
	}
	var got []string
	for _, req := range c.sent {
		for _, ru := range req.Requests {
			if v := ru.GetRefresh(); v != nil {
				if v.From.GetWallTime() != 7 {
					t.Errorf("a piece asks for changes since %v", v.From)
				}
				got = append(got, fmt.Sprintf("%s-%s", v.StartKey, v.EndKey))
			}
		}
	}
	slices.Sort(got)
	if want := []string{"b-g", "g-k", "k-p", "p-"}; !slices.Equal(got, want) {
		t.Errorf("the pieces are %v, want %v", got, want)
	}
}

// If several ranges object, the transaction should hear what decides its fate. If all it
// has to do is to move its snapshot, then far enough for all of them.
func TestGravestErrorWins(t *testing.T) {
	tooOld := func(at int64) *pb.Error {
		return &pb.Error{Detail: &pb.Error_SnapshotTooOld{SnapshotTooOld: &pb.SnapshotTooOldError{
			RetryTimestamp: pb.FromHLC(hlc.Timestamp{WallTime: at})}}}
	}
	retry := &pb.Error{Message: "retry", Detail: &pb.Error_TxnRetry{TxnRetry: &pb.TxnRetryError{}}}
	other := &pb.Error{Message: "other"}
	for _, tc := range []struct {
		name string
		errs [3]*pb.Error // of the ranges
		want *pb.Error
	}{
		{"none", [3]*pb.Error{}, nil},
		{"the later snapshot", [3]*pb.Error{tooOld(5), tooOld(9), tooOld(7)}, tooOld(9)},
		{"start over", [3]*pb.Error{tooOld(5), retry, other}, retry},
		{"another problem", [3]*pb.Error{other, tooOld(5), nil}, other},
	} {
		c := newFakeCluster("g", "p")
		c.answer = func(_ int32, req *pb.BatchRequest) (*pb.BatchResponse, error) {
			for i, desc := range c.ranges {
				if desc.RangeId == req.Header.RangeId && tc.errs[i] != nil && req.Requests[0].GetPut() != nil {
					return &pb.BatchResponse{Error: tc.errs[i]}, nil
				}
			}
			return nil, nil
		}
		resp, err := batch(t, New(c), nil, put("a", "v"), put("h", "v"), put("q", "v"))
		if err != nil || !proto.Equal(resp.Error, tc.want) {
			t.Errorf("%s: got %v, %v; want %v", tc.name, resp.GetError(), err, tc.want)
		}
	}
}

// Nobody knows what has become of a batch that was not answered. So the router must not
// send it again by itself. But it should not ask the same node the next time.
func TestUnansweredBatchIsNotRepeated(t *testing.T) {
	c := newFakeCluster()
	r := New(c)
	if _, err := batch(t, r, nil, put("a", "1")); err != nil {
		t.Fatal(err)
	}
	c.down, c.leaders[1] = 1, 2
	if _, err := batch(t, r, nil, put("a", "2")); err == nil || c.data["a"] != "1" {
		t.Fatalf("got %v from a node that is down, and the value is %q", err, c.data["a"])
	}
	if _, err := batch(t, r, nil, put("a", "3")); err != nil || c.data["a"] != "3" {
		t.Errorf("the next batch did not find the new leader: %v", err)
	}
}

func TestBatchWaitsForALeader(t *testing.T) {
	c := newFakeCluster()
	c.leaders[1] = 0
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := New(c).Batch(ctx, &pb.BatchRequest{Requests: []*pb.RequestUnion{get("a")}}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("without a leader: %v, want to wait until the deadline", err)
	}
	time.AfterFunc(50*time.Millisecond, func() { c.mu.Lock(); c.leaders[1] = 3; c.mu.Unlock() })
	if _, err := batch(t, New(c), nil, get("a")); err != nil {
		t.Error(err)
	}
}
