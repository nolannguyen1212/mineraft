package server

import (
	"context"
	"errors"
	"maps"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"time"

	"google.golang.org/grpc"

	"github.com/nolannguyen1212/mineraft/internal/config"
	"github.com/nolannguyen1212/mineraft/internal/logger"
	"github.com/nolannguyen1212/mineraft/internal/observe"
	"github.com/nolannguyen1212/mineraft/internal/raft"
	"github.com/nolannguyen1212/mineraft/internal/storage"
	"github.com/nolannguyen1212/mineraft/internal/transport"
)

const debugShutdownTimeout = 5 * time.Second

type Server struct {
	addr      string
	debugAddr string
	debug     *http.Server
	client    *transport.Client
	raft      *raft.Server
	grpc      *grpc.Server
}

func New(cfg config.Config) (*Server, error) {
	node := raft.NewNode(cfg.ID, slices.Collect(maps.Keys(cfg.Peers)))
	id := node.Status().ID

	recorder := &observe.Recorder{}

	node.SetObserver(func(state raft.NodeState, term int64) {
		recorder.Add(observe.Message{
			Kind: observe.RoleKind(state),
			From: id,
			Term: term,
		})
	})

	client, err := transport.NewClient(id, cfg.Peers, cfg.RPCTimeout, recorder)
	if err != nil {
		return nil, err
	}

	store := storage.NewFileStore(filepath.Join(cfg.DataDir, id+".json"))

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

	s := &Server{
		addr:   cfg.Addr,
		client: client,
		raft:   raftServer,
		grpc:   transport.NewGRPCServer(raftServer),
	}

	if cfg.DebugAddr != "" {
		s.debugAddr = cfg.DebugAddr
		s.debug = &http.Server{
			Handler:           observe.Handler(raftServer, recorder, s),
			ReadHeaderTimeout: 5 * time.Second,
		}
	}

	return s, nil
}

func (s *Server) Run(ctx context.Context) error {
	listener, err := net.Listen("tcp", s.addr)
	if err != nil {
		return errors.Join(err, s.client.Close())
	}

	debugListener, err := s.listenDebug()
	if err != nil {
		return errors.Join(err, listener.Close(), s.client.Close())
	}

	s.raft.Start(ctx)

	status := s.raft.Status()

	logger.Logger.Info("server started", "id", status.ID, "addr", s.addr, "term", status.Term)

	if debugListener != nil {
		go s.serveDebug(debugListener)
	}

	go func() {
		<-ctx.Done()

		logger.Logger.Info("server stopping", "id", status.ID)

		s.stopDebug()
		s.grpc.GracefulStop()
	}()

	return errors.Join(s.grpc.Serve(listener), s.client.Close())
}

func (s *Server) AddPeer(id, addr string) error {
	if err := s.client.AddPeer(id, addr); err != nil {
		return err
	}

	s.raft.AddPeer(id)

	return nil
}

func (s *Server) listenDebug() (net.Listener, error) {
	if s.debug == nil {
		return nil, nil
	}

	return net.Listen("tcp", s.debugAddr)
}

func (s *Server) serveDebug(listener net.Listener) {
	if err := s.debug.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Logger.Error("debug server stopped", "error", err)
	}
}

func (s *Server) stopDebug() {
	if s.debug == nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), debugShutdownTimeout)
	defer cancel()

	if err := s.debug.Shutdown(ctx); err != nil {
		logger.Logger.Error("debug server shutdown", "error", err)
	}
}
