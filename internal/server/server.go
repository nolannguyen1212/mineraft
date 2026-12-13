package server

import (
	"context"
	"errors"
	"maps"
	"net"
	"path/filepath"
	"slices"

	"google.golang.org/grpc"

	"github.com/nolannguyen1212/mineraft/internal/config"
	"github.com/nolannguyen1212/mineraft/internal/logger"
	"github.com/nolannguyen1212/mineraft/internal/raft"
	"github.com/nolannguyen1212/mineraft/internal/storage"
	"github.com/nolannguyen1212/mineraft/internal/transport"
)

type Server struct {
	addr   string
	client *transport.Client
	raft   *raft.Server
	grpc   *grpc.Server
}

func New(cfg config.Config) (*Server, error) {
	client, err := transport.NewClient(cfg.Peers, cfg.RPCTimeout)
	if err != nil {
		return nil, err
	}

	node := raft.NewNode(cfg.ID, slices.Collect(maps.Keys(cfg.Peers)))
	store := storage.NewFileStore(filepath.Join(cfg.DataDir, node.Status().ID+".json"))

	state, err := store.Load()
	if err != nil {
		_ = client.Close()
		return nil, err
	}

	node.Restore(state)

	raftServer := raft.NewServer(
		node,
		client,
		store,
		raft.Config{
			ElectionTimeout:   cfg.ElectionTimeout,
			HeartbeatInterval: cfg.HeartbeatInterval,
		},
	)

	return &Server{
		addr:   cfg.Addr,
		client: client,
		raft:   raftServer,
		grpc:   transport.NewGRPCServer(raftServer),
	}, nil
}

func (s *Server) Run(ctx context.Context) error {
	listener, err := net.Listen("tcp", s.addr)
	if err != nil {
		return errors.Join(err, s.client.Close())
	}

	s.raft.Start(ctx)

	status := s.raft.Status()

	logger.Logger.Info("server started", "id", status.ID, "addr", s.addr, "term", status.Term)

	go func() {
		<-ctx.Done()

		logger.Logger.Info("server stopping", "id", status.ID)
		s.grpc.GracefulStop()
	}()

	return errors.Join(s.grpc.Serve(listener), s.client.Close())
}
