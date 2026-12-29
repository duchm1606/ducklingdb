// Package router brings requests to the ranges that hold their keys.
//
// The descriptors of all ranges are stored in an index, which is a part of the first
// range and is written by the leaders of the ranges; see package placement. A router
// looks up what it needs, and learns about changes from the nodes that it asks in vain.
package router

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
	"google.golang.org/protobuf/proto"
)

const (
	minBackoff = 5 * time.Millisecond
	maxBackoff = 100 * time.Millisecond

	// lookahead is how many entries of the index are read at once.
	lookahead = 64
)

// Nodes is how a router reaches others.
type Nodes interface {
	// Self returns the ID of the node that the router is on.
	Self() int32
	// Send has the store of a node execute a batch for one range. An error means that it
	// is unknown whether the batch took effect.
	Send(ctx context.Context, node int32, req *pb.BatchRequest) (*pb.BatchResponse, error)
	// FirstRange returns what is known about the range at the beginning of the keyspace,
	// which holds the index. It may be nil.
	FirstRange() *pb.RangeDescriptor
}

// Router is safe for concurrent use.
type Router struct {
	nodes Nodes
	cache cache
}

func New(nodes Nodes) *Router { return &Router{nodes: nodes} }

// part is a piece of a batch that is for a single range.
type part struct {
	desc *pb.RangeDescriptor
	reqs []*pb.RequestUnion
	// from has the position in the original batch of each of reqs.
	from []int
	last bool // to be sent when all others have succeeded
}

// Batch executes a batch of any size, by sending each range what concerns it. A Scan only
// goes to the range where it starts.
//
// Requests for different ranges are executed at the same time, except that a transaction
// ends when everything else has been done. If some of them fail, the response has the
// error, and says which of the others have been executed. An error means that this is not
// known, or that ctx ended before a leader was found.
func (r *Router) Batch(ctx context.Context, req *pb.BatchRequest) (*pb.BatchResponse, error) {
	parts, err := r.divide(ctx, req)
	if err != nil {
		return nil, err
	}
	m := &merger{resp: &pb.BatchResponse{Responses: make([]*pb.ResponseUnion, len(req.Requests))}}
	for i := range m.resp.Responses {
		m.resp.Responses[i] = &pb.ResponseUnion{}
	}
	send := func(p *part) { m.add(p, func() (*pb.BatchResponse, error) { return r.send(ctx, req.Header, p) }) }

	var others sync.WaitGroup
	var last *part
	for i, p := range parts {
		switch {
		case p.last:
			last = p
		case i == len(parts)-1:
			send(p) // no need for another goroutine
		default:
			others.Go(func() { send(p) })
		}
	}
	others.Wait()
	if last != nil && m.err == nil && m.resp.Error == nil {
		send(last)
	}
	if m.err != nil {
		return nil, m.err
	}
	return m.resp, nil
}

// divide cuts a batch at the boundaries of ranges. The order within a range stays.
func (r *Router) divide(ctx context.Context, req *pb.BatchRequest) ([]*part, error) {
	var parts []*part
	byRange := make(map[int64]*part)
	for i, ru := range req.Requests {
		span := ru.Span(req.Header.GetTxn())
		for {
			desc, err := r.lookup(ctx, span.Start)
			if err != nil {
				return nil, err
			}
			p := byRange[desc.RangeId]
			if p == nil {
				p = &part{desc: desc}
				byRange[desc.RangeId] = p
				parts = append(parts, p)
			}
			piece := ru
			if v := ru.GetRefresh(); v != nil {
				in := span.Clip(desc.Span())
				piece = &pb.RequestUnion{Value: &pb.RequestUnion_Refresh{Refresh: &pb.RefreshRequest{
					StartKey: in.Start, EndKey: in.End, From: v.From}}}
			}
			p.reqs, p.from = append(p.reqs, piece), append(p.from, i)
			p.last = p.last || ru.GetEndTxn() != nil
			if ru.GetRefresh() == nil || desc.Span().Covers(span) {
				break
			}
			span.Start = desc.EndKey
		}
	}
	return parts, nil
}

// send has one part executed, wherever its range is led. If it turns out that the range
// no longer holds all the keys, it is divided again.
func (r *Router) send(ctx context.Context, header *pb.Header, p *part) (*pb.BatchResponse, error) {
	h := &pb.Header{}
	if header != nil {
		h = proto.CloneOf(header)
	}
	h.RangeId = p.desc.RangeId
	req := &pb.BatchRequest{Header: h, Requests: p.reqs}
	for backoff := time.Duration(0); ; {
		node := r.cache.node(p.desc, r.nodes.Self())
		resp, err := r.nodes.Send(ctx, node, req)
		if err != nil {
			r.cache.miss(p.desc)
			return nil, fmt.Errorf("range %d on node %d: %w", h.RangeId, node, err)
		}
		if resp.Misrouted == nil {
			r.cache.leads(p.desc, node)
			return resp, nil
		}
		for _, desc := range resp.Misrouted.Ranges {
			r.cache.add(desc)
		}
		if leader := resp.Misrouted.LeaderNodeId; leader != 0 && leader != node {
			r.cache.leads(p.desc, leader)
		} else {
			r.cache.miss(p.desc)
		}
		if desc := r.cache.find(p.reqs[0].Span(h.Txn).Start); desc != p.desc {
			return r.Batch(ctx, req)
		}
		// Everyone may be waiting for an election.
		if backoff > 0 {
			if err := sleep(ctx, backoff); err != nil {
				return nil, err
			}
		}
		backoff = min(max(2*backoff, minBackoff), maxBackoff)
	}
}

// lookup returns the range that holds key.
func (r *Router) lookup(ctx context.Context, key []byte) (*pb.RangeDescriptor, error) {
	for backoff := minBackoff; ; backoff = min(2*backoff, maxBackoff) {
		if desc := r.cache.find(key); desc != nil {
			return desc, nil
		}
		// What the sources say may be older than what we know. Then it is not of use.
		if desc := r.nodes.FirstRange(); desc != nil && desc.Span().Contains(key) {
			r.cache.add(desc)
		}
		if desc := r.cache.find(key); desc != nil {
			return desc, nil
		}
		if bytes.Compare(key, keys.MinUser) >= 0 {
			if err := r.readIndex(ctx, key); err != nil {
				return nil, fmt.Errorf("look up the range of %q: %w", key, err)
			}
			if desc := r.cache.find(key); desc != nil {
				return desc, nil
			}
		}
		// The first range has not been found, or the index does not yet have what became of
		// a range that was split.
		if err := sleep(ctx, backoff); err != nil {
			return nil, err
		}
	}
}

// readIndex adds to the cache what the index has for key, and for what comes after it. Who
// needs one range will often need the next, too.
func (r *Router) readIndex(ctx context.Context, key []byte) error {
	span := keys.RangeIndexAfter(key)
	resp, err := r.Batch(ctx, &pb.BatchRequest{Requests: []*pb.RequestUnion{{Value: &pb.RequestUnion_Scan{
		Scan: &pb.ScanRequest{StartKey: span.Start, EndKey: span.End, MaxKeys: lookahead}}}}})
	if err != nil {
		return err
	}
	if resp.Error != nil {
		return errors.New(resp.Error.Message)
	}
	for _, row := range resp.Responses[0].GetScan().Rows {
		desc := &pb.RangeDescriptor{}
		if err := proto.Unmarshal(row.Value.RawBytes, desc); err != nil {
			return fmt.Errorf("the entry %q is damaged: %w", row.Key, err)
		}
		r.cache.add(desc)
	}
	return nil
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-time.After(d):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// merger puts the responses to the parts of a batch together.
type merger struct {
	mu   sync.Mutex
	resp *pb.BatchResponse
	err  error
}

func (m *merger) add(p *part, send func() (*pb.BatchResponse, error)) {
	resp, err := send()
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		m.err = err
		return
	}
	for i, one := range resp.Responses {
		if one.Value != nil {
			m.resp.Responses[p.from[i]] = one
		}
	}
	m.resp.WriteTimestamp = latest(m.resp.WriteTimestamp, resp.WriteTimestamp)
	m.resp.Now = latest(m.resp.Now, resp.Now)
	for node, ts := range resp.Observed {
		if m.resp.Observed == nil {
			m.resp.Observed = make(map[int32]*pb.Timestamp)
		}
		m.resp.Observed[node] = ts
	}
	m.resp.Error = graver(m.resp.Error, resp.Error)
}

func latest(a, b *pb.Timestamp) *pb.Timestamp {
	if b == nil || a != nil && !pb.ToHLC(a).Less(pb.ToHLC(b)) {
		return a
	}
	return b
}

// graver returns the error that matters more. If a transaction has to start over, there
// is no use in anything else. If all that it has to do is to move its snapshot, it should
// do so far enough for everyone.
func graver(a, b *pb.Error) *pb.Error {
	rank := func(e *pb.Error) int {
		switch {
		case e == nil:
			return 0
		case e.GetSnapshotTooOld() != nil:
			return 1
		case e.GetTxnRetry() == nil:
			return 2
		default:
			return 3
		}
	}
	switch ra, rb := rank(a), rank(b); {
	case ra < rb:
		return b
	case ra == 1 && rb == 1:
		retry := func(e *pb.Error) hlc.Timestamp { return pb.ToHLC(e.GetSnapshotTooOld().RetryTimestamp) }
		if retry(a).Less(retry(b)) {
			return b
		}
	}
	return a
}
