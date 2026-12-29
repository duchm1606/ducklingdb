package rpc

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestServerStartStop(t *testing.T) {
	srv, err := NewServer(":0", nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	addr := srv.Addr()
	if addr == "" {
		t.Fatal("Addr() returned empty string")
	}

	srv.Start()
	srv.Stop()
}

func TestHeartbeatRoundTrip(t *testing.T) {
	wall := hlc.NewManualClock(1000)
	clock := hlc.NewClock(wall, 500*time.Millisecond)

	srv, err := NewServer(":0", nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	pb.RegisterInternalServer(srv.GRPCServer(), NewHeartbeatService(clock, 1))
	srv.Start()
	defer srv.Stop()

	rpcCtx := NewContext(nil)
	defer rpcCtx.Close()

	conn, err := rpcCtx.GRPCDialNode(srv.Addr())
	if err != nil {
		t.Fatalf("GRPCDialNode: %v", err)
	}

	client := pb.NewInternalClient(conn)
	resp, err := client.Heartbeat(context.Background(), &pb.PingRequest{
		NodeId:     2,
		ServerTime: pb.FromHLC(hlc.Timestamp{WallTime: 500, Logical: 0}),
	})
	if err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}

	if resp.NodeId != 1 {
		t.Fatalf("node_id: got %d, want 1", resp.NodeId)
	}
	if resp.ServerTime == nil {
		t.Fatal("server_time is nil")
	}
	if resp.ServerTime.WallTime == 0 {
		t.Fatal("server_time.wall_time is zero")
	}
}

func TestConnectionPoolCaching(t *testing.T) {
	srv, err := NewServer(":0", nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	srv.Start()
	defer srv.Stop()

	rpcCtx := NewContext(nil)
	defer rpcCtx.Close()

	conn1, err := rpcCtx.GRPCDialNode(srv.Addr())
	if err != nil {
		t.Fatalf("first dial: %v", err)
	}

	conn2, err := rpcCtx.GRPCDialNode(srv.Addr())
	if err != nil {
		t.Fatalf("second dial: %v", err)
	}

	if conn1 != conn2 {
		t.Fatal("expected same connection for same address, got different pointers")
	}
}

func TestHeartbeatUpdatesHLC(t *testing.T) {
	wall := hlc.NewManualClock(1000)
	clock := hlc.NewClock(wall, 500*time.Millisecond)

	srv, err := NewServer(":0", nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	pb.RegisterInternalServer(srv.GRPCServer(), NewHeartbeatService(clock, 1))
	srv.Start()
	defer srv.Stop()

	rpcCtx := NewContext(nil)
	defer rpcCtx.Close()

	conn, err := rpcCtx.GRPCDialNode(srv.Addr())
	if err != nil {
		t.Fatalf("GRPCDialNode: %v", err)
	}

	client := pb.NewInternalClient(conn)

	// Send a heartbeat with a timestamp far in the future.
	futureTS := hlc.Timestamp{WallTime: 999999, Logical: 0}
	resp, err := client.Heartbeat(context.Background(), &pb.PingRequest{
		NodeId:     2,
		ServerTime: pb.FromHLC(futureTS),
	})
	if err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}

	// The server's clock should have advanced past the future timestamp
	// because HLC.Update propagates causality.
	serverTS := pb.ToHLC(resp.ServerTime)
	if !futureTS.Less(serverTS) {
		t.Fatalf("server clock did not advance past future timestamp: server=%v, sent=%v",
			serverTS, futureTS)
	}
}

// gossipEcho answers with what it gets.
type gossipEcho struct {
	pb.UnimplementedGossipServiceServer
}

func (gossipEcho) Gossip(stream pb.GossipService_GossipServer) error {
	msg, err := stream.Recv()
	if err != nil {
		return err
	}
	return stream.Send(msg)
}

// startTestServer runs a server of a cluster at addr.
func startTestServer(t *testing.T, addr string, cluster []byte) *Server {
	t.Helper()
	srv, err := NewServer(addr, cluster)
	if err != nil {
		t.Fatal(err)
	}
	clock := hlc.NewClock(hlc.SystemWallClock(), 500*time.Millisecond)
	pb.RegisterInternalServer(srv.GRPCServer(), NewHeartbeatService(clock, 1))
	pb.RegisterGossipServiceServer(srv.GRPCServer(), gossipEcho{})
	srv.Start()
	t.Cleanup(srv.Stop)
	return srv
}

func TestNodesOfOtherClustersAreRefused(t *testing.T) {
	// Any bytes can be a part of an ID.
	ours, theirs := []byte("\x00\xff1234567890ab,\n"), []byte("\x00\xff1234567890ab,\r")
	srv := startTestServer(t, "127.0.0.1:0", ours)
	for _, tc := range []struct {
		name    string
		cluster []byte
		want    codes.Code
	}{{"member", ours, codes.OK}, {"member of another cluster", theirs, codes.FailedPrecondition}, {"client", nil, codes.OK}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			c := NewContext(tc.cluster)
			defer c.Close()
			conn, err := c.GRPCDialNode(srv.Addr())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := pb.NewInternalClient(conn).Heartbeat(ctx, &pb.PingRequest{}); status.Code(err) != tc.want {
				t.Errorf("a call returned %v, want %v", err, tc.want)
			}
			stream, err := pb.NewGossipServiceClient(conn).Gossip(ctx)
			if err != nil {
				t.Fatal(err)
			}
			_ = stream.Send(&pb.GossipMessage{}) // Recv says what is wrong
			if _, err := stream.Recv(); status.Code(err) != tc.want {
				t.Errorf("a stream returned %v, want %v", err, tc.want)
			}
		})
	}
}

// The others have to notice soon when a node is back after a long time.
func TestReconnectsSoon(t *testing.T) {
	srv, err := NewServer("127.0.0.1:0", nil)
	if err != nil {
		t.Fatal(err)
	}
	addr := srv.Addr()
	srv.Stop() // this node is down

	c := NewContext(nil)
	defer c.Close()
	conn, err := c.GRPCDialNode(addr)
	if err != nil {
		t.Fatal(err)
	}
	call := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := pb.NewInternalClient(conn).Heartbeat(ctx, &pb.PingRequest{})
		return err
	}
	for start := time.Now(); time.Since(start) < 4*time.Second; time.Sleep(50 * time.Millisecond) {
		if call() == nil {
			t.Fatal("precondition: there should be nobody at the address")
		}
	}
	startTestServer(t, addr, nil)
	back := time.Now()
	err = errors.New("not tried yet")
	for ; err != nil && time.Since(back) < 2*time.Second; time.Sleep(20 * time.Millisecond) {
		err = call()
	}
	if err != nil {
		t.Errorf("the node was not reached within 2 seconds after it came back: %v", err)
	}
}
