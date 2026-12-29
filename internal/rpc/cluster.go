package rpc

import (
	"bytes"
	"context"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// clusterKey names the metadata of a call that has the ID of the caller's cluster.
//
// A node that has lost its disk and founds a cluster of its own is still at the address
// where the others expect a member of theirs, with the same node ID. If they were to talk to
// each other, it would destroy both clusters. Who does not claim to belong to any, like a
// client or a node that wants to join, is welcome everywhere.
const clusterKey = "cluster-bin" // the suffix allows for any bytes

// membership implements credentials.PerRPCCredentials.
type membership []byte

func (m membership) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{clusterKey: string(m)}, nil
}

func (m membership) RequireTransportSecurity() bool { return false }

// check returns an error if the call that ctx belongs to comes from another cluster.
func (m membership) check(ctx context.Context) error {
	for _, theirs := range metadata.ValueFromIncomingContext(ctx, clusterKey) {
		if !bytes.Equal([]byte(theirs), m) {
			return status.Error(codes.FailedPrecondition, fmt.Sprintf("this is a node of cluster %x, not of %x", []byte(m), theirs))
		}
	}
	return nil
}

func (m membership) unary(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
	if err := m.check(ctx); err != nil {
		return nil, err
	}
	return handle(ctx, req)
}

func (m membership) stream(srv any, s grpc.ServerStream, _ *grpc.StreamServerInfo, handle grpc.StreamHandler) error {
	if err := m.check(s.Context()); err != nil {
		return err
	}
	return handle(srv, s)
}
