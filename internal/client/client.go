// Package client provides a redirect-following client for the DucklingDB node
// API. A request that reaches a non-leader comes back with a NotLeaderError
// carrying the leader's address (see internal/proto NotLeaderError); the client
// transparently redials the leader and retries, so callers do not have to know
// which node currently leads.
package client

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/rpc"
)

// maxRedirects bounds how many leader redirects a single call will follow before
// giving up, so a redirect loop (e.g. two nodes disagreeing about the leader)
// cannot hang the caller.
const maxRedirects = 10

// redirectBackoff is how long to wait before retrying when the contacted node is
// a follower but does not yet know the leader's address (a redirect with an
// empty address, seen during an election).
const redirectBackoff = 50 * time.Millisecond

// ErrTooManyRedirects is returned when a call is redirected more than
// maxRedirects times without reaching a leader.
var ErrTooManyRedirects = errors.New("client: too many leader redirects")

// Client talks to a DucklingDB cluster, following NotLeaderError redirects to
// whichever node currently leads. It is safe for concurrent use; the best-known
// leader address is remembered so a steady cluster is reached in one hop after the
// first redirect.
//
// When the node it is talking to becomes unreachable, the call fails and the
// client moves on to another node it knows for the next one. It does not retry
// by itself: a connection that breaks mid-request leaves it unknown whether the
// request took effect, and only the caller can tell if repeating it is safe.
type Client struct {
	rpcCtx *rpc.Context

	mu    sync.Mutex
	addr  string
	known []string // every address seen, in rotation order
}

// New returns a Client that starts by contacting the first of addrs. Listing
// more than one lets it survive the loss of that node before any redirect has
// taught it about the others.
func New(addrs ...string) *Client {
	return &Client{rpcCtx: rpc.NewContext(), addr: addrs[0], known: slices.Clone(addrs)}
}

// Close releases pooled connections.
func (c *Client) Close() { c.rpcCtx.Close() }

// ExecSQL runs sql, following leader redirects. The returned SQLResponse never
// has NotLeader set — a redirect is followed, not surfaced.
func (c *Client) ExecSQL(ctx context.Context, sql string) (*pb.SQLResponse, error) {
	return call(ctx, c, func(node pb.InternalClient) (*pb.SQLResponse, error) {
		return node.ExecSQL(ctx, &pb.SQLRequest{Sql: sql})
	})
}

// Batch runs a KV batch, following leader redirects. The returned BatchResponse
// never has NotLeader set.
func (c *Client) Batch(ctx context.Context, req *pb.BatchRequest) (*pb.BatchResponse, error) {
	return call(ctx, c, func(node pb.InternalClient) (*pb.BatchResponse, error) {
		return node.Batch(ctx, req)
	})
}

// call sends a request to the leader, wherever that turns out to be.
func call[R interface{ GetNotLeader() *pb.NotLeaderError }](
	ctx context.Context, c *Client, send func(pb.InternalClient) (R, error)) (R, error) {
	var none R
	for range maxRedirects {
		addr := c.currentAddr()
		conn, err := c.rpcCtx.GRPCDialNode(addr)
		if err != nil {
			return none, err
		}
		resp, err := send(pb.NewInternalClient(conn))
		if err != nil {
			c.leaveUnreachable(addr, err)
			return none, err
		}
		if resp.GetNotLeader() == nil {
			return resp, nil
		}
		if err := c.followRedirect(ctx, addr, resp.GetNotLeader()); err != nil {
			return none, err
		}
	}
	return none, ErrTooManyRedirects
}

func (c *Client) currentAddr() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.addr
}

// leaveUnreachable makes the next call start at a different known node if err
// says that the one at addr could not serve us at all.
func (c *Client) leaveUnreachable(addr string, err error) {
	if code := status.Code(err); code != codes.Unavailable && code != codes.DeadlineExceeded {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.addr == addr { // unless another call has already moved on
		c.addr = c.known[(slices.Index(c.known, addr)+1)%len(c.known)]
	}
}

// followRedirect points the client at the leader named by the node at from. When
// the leader's address is known it switches immediately; when it is unknown
// (mid-election), it waits briefly so the next attempt retries the same node once a
// leader has settled. Returns ctx.Err() if the context expires during the wait.
func (c *Client) followRedirect(ctx context.Context, from string, nl *pb.NotLeaderError) error {
	if addr := nl.GetLeaderAddress(); addr != "" && addr != from {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.addr = addr
		if !slices.Contains(c.known, addr) {
			c.known = append(c.known, addr)
		}
		return nil
	}
	select {
	case <-time.After(redirectBackoff):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
