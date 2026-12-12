package server

import (
	"context"
	"maps"
	"net"
	"slices"

	"google.golang.org/grpc"

	"github.com/nolannguyen1212/mineraft/internal/config"
	"github.com/nolannguyen1212/mineraft/internal/logger"
	"github.com/nolannguyen1212/mineraft/internal/raft"
	"github.com/nolannguyen1212/mineraft/internal/transport"
)

type Server struct {
	addr string
	raft *raft.Server
	grpc *grpc.Server
}

func New(cfg config.Config) (*Server, error) {
	client, err := transport.NewClient(cfg.Peers, cfg.RPCTimeout)
	if err != nil {
		return nil, err
	}

	raftServer := raft.NewServer(
		raft.NewNode(cfg.ID, slices.Collect(maps.Keys(cfg.Peers))),
		client,
		raft.Config{
			ElectionTimeout:   cfg.ElectionTimeout,
			HeartbeatInterval: cfg.HeartbeatInterval,
		},
	)

	return &Server{
		addr: cfg.Addr,
		raft: raftServer,
		grpc: transport.NewGRPCServer(raftServer),
	}, nil
}

func (s *Server) Run(ctx context.Context) error {
	listener, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}

	s.raft.Start(ctx)

	logger.Logger.Info("server started", "id", s.raft.Status().ID, "addr", s.addr)

	return s.grpc.Serve(listener)
}
