package transport

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"github.com/nolannguyen1212/mineraft/internal/raft"
	raftv1 "github.com/nolannguyen1212/mineraft/proto/raft/v1"
)

type Handler struct {
	raftv1.UnimplementedRaftServiceServer

	server *raft.Server
}

func NewHandler(server *raft.Server) *Handler {
	return &Handler{server: server}
}

func (h *Handler) RequestVote(
	_ context.Context,
	req *raftv1.RequestVoteRequest,
) (*raftv1.RequestVoteResponse, error) {
	return h.server.HandleVoteRequest(req), nil
}

func (h *Handler) AppendEntries(
	_ context.Context,
	req *raftv1.AppendEntriesRequest,
) (*raftv1.AppendEntriesResponse, error) {
	return h.server.HandleAppendEntries(req), nil
}

func NewGRPCServer(server *raft.Server) *grpc.Server {
	grpcServer := grpc.NewServer()

	raftv1.RegisterRaftServiceServer(grpcServer, NewHandler(server))
	healthpb.RegisterHealthServer(grpcServer, health.NewServer())
	reflection.Register(grpcServer)

	return grpcServer
}
