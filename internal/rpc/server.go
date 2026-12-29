package rpc

import (
	"net"

	"google.golang.org/grpc"
)

// MaxMessageBytes is the ceiling for a single gRPC message in either direction. The
// largest are batches of a transaction that writes a lot at once, and the Raft entries that
// come of them. gRPC's default of 4 MiB would be too little. A statement that needs more
// than this fails; snapshots are sent in pieces.
const MaxMessageBytes = 64 << 20

type Server struct {
	grpcServer *grpc.Server
	listener   net.Listener
}

// NewServer listens at addr. It refuses calls from members of clusters other than this one.
func NewServer(addr string, cluster []byte) (*Server, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	return &Server{
		grpcServer: grpc.NewServer(
			grpc.MaxRecvMsgSize(MaxMessageBytes),
			grpc.MaxSendMsgSize(MaxMessageBytes),
			grpc.UnaryInterceptor(membership(cluster).unary),
			grpc.StreamInterceptor(membership(cluster).stream),
		),
		listener: lis,
	}, nil
}

func (s *Server) GRPCServer() *grpc.Server {
	return s.grpcServer
}

func (s *Server) Addr() string {
	return s.listener.Addr().String()
}

func (s *Server) Start() {
	go s.grpcServer.Serve(s.listener)
}

func (s *Server) Stop() {
	s.grpcServer.GracefulStop()
	s.listener.Close() // the line above only does that after Start
}
