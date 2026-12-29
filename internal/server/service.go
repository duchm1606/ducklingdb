package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/kv/placement"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/rpc"
)

// statusTimeout is how long Status tries to find out about the ranges.
const statusTimeout = 3 * time.Second

// internalService serves requests of other nodes, and of clients that do not speak SQL.
type internalService struct {
	*rpc.HeartbeatService
	node *Node
}

// unavailable reports that a request got no answer although nothing was wrong with
// it, using the code that tells clients so.
func unavailable(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	return status.Error(codes.Unavailable, err.Error())
}

// Batch serves the KV API. A batch that does not say for which range it is comes from a
// client that wants this node to take care of it.
func (s *internalService) Batch(ctx context.Context, req *pb.BatchRequest) (*pb.BatchResponse, error) {
	send := s.node.store.Send
	if req.Header.GetRangeId() == 0 {
		send = s.node.router.Batch
	}
	resp, err := send(ctx, req)
	if err != nil {
		return nil, unavailable(err)
	}
	return resp, nil
}

func (s *internalService) AllocateNodeID(ctx context.Context, _ *pb.AllocateNodeIDRequest) (*pb.NodeIdentity, error) {
	id, err := placement.NextID(ctx, s.node.db, keys.LastNodeID)
	if err != nil {
		return nil, unavailable(err)
	}
	return &pb.NodeIdentity{NodeId: int32(id), ClusterId: s.node.id.ClusterId}, nil
}

func (s *internalService) Status(ctx context.Context, _ *pb.StatusRequest) (*pb.StatusResponse, error) {
	resp := &pb.StatusResponse{Self: s.node.id, Nodes: s.node.Members()}
	ctx, cancel := context.WithTimeout(ctx, statusTimeout)
	defer cancel()
	ranges, err := placement.Ranges(ctx, s.node.db)
	if errors.Is(err, context.DeadlineExceeded) {
		err = fmt.Errorf("no answer within %v, which is what happens if too many nodes are down", statusTimeout)
	}
	if err != nil {
		resp.RangesError = err.Error()
	}
	resp.Ranges = ranges
	return resp, nil
}
