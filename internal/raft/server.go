package raft

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	raftv1 "github.com/nolannguyen1212/mineraft/proto/raft/v1"
)

type Config struct {
	ElectionTimeout   time.Duration
	HeartbeatInterval time.Duration
}

type Server struct {
	mu        sync.Mutex
	node      *Node
	transport Transport
	store     Store
	cfg       Config
	saved     PersistentState

	timerStart time.Time
	timerTotal time.Duration

	resetElection chan struct{}
}

func NewServer(node *Node, transport Transport, store Store, cfg Config) *Server {
	return &Server{
		node:          node,
		transport:     transport,
		store:         store,
		cfg:           cfg,
		saved:         node.persistentState(),
		resetElection: make(chan struct{}, 1),
	}
}

func (s *Server) Start(ctx context.Context) {
	go s.runElection(ctx)
	go s.runHeartbeat(ctx)
}

func (s *Server) AddPeer(id NodeID) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.node.addPeer(id)
}

func (s *Server) Peers() []NodeID {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.node.peers)
}

func (s *Server) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.node.Status()
}

func (s *Server) HandleVoteRequest(req *raftv1.RequestVoteRequest) (*raftv1.RequestVoteResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	resp := s.node.HandleVoteRequest(req)
	if err := s.persist(); err != nil {
		return nil, err
	}

	if resp.GetVoteGranted() {
		s.restartElectionTimer()
	}

	return resp, nil
}

func (s *Server) HandleHeartbeat(req *raftv1.HeartbeatRequest) (*raftv1.HeartbeatResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	resp := s.node.HandleHeartbeat(req)
	if err := s.persist(); err != nil {
		return nil, err
	}

	if resp.GetTerm() == req.GetTerm() {
		s.restartElectionTimer()
	}

	return resp, nil
}

func (s *Server) persist() error {
	state := s.node.persistentState()
	if state == s.saved {
		return nil
	}

	if err := s.store.Save(state); err != nil {
		return err
	}

	s.saved = state

	return nil
}

func (s *Server) persistOrLog() {
	if err := s.persist(); err != nil {
		slog.Error("persist state", "error", err)
	}
}

func (s *Server) restartElectionTimer() {
	select {
	case s.resetElection <- struct{}{}:
	default:
	}
}

func (s *Server) ElectionTimer() (time.Duration, time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.timerTotal == 0 {
		return 0, 0
	}

	return time.Since(s.timerStart), s.timerTotal
}

func (s *Server) startElectionTimer() time.Duration {
	timeout := s.randomTimeout()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.timerStart = time.Now()
	s.timerTotal = timeout

	return timeout
}

func (s *Server) runElection(ctx context.Context) {
	for {
		select {
		case <-time.After(s.startElectionTimer()):
			s.startElection(ctx)
		case <-s.resetElection:
		case <-ctx.Done():
			return
		}
	}
}

func (s *Server) randomTimeout() time.Duration {
	return s.cfg.ElectionTimeout + rand.N(s.cfg.ElectionTimeout)
}

func (s *Server) startElection(ctx context.Context) {
	s.mu.Lock()

	if s.node.state == Leader {
		s.mu.Unlock()
		return
	}

	req := s.node.StartElection()
	if err := s.persist(); err != nil {
		s.mu.Unlock()
		slog.Error("persist state", "error", err)

		return
	}

	peers := slices.Clone(s.node.peers)

	s.mu.Unlock()

	var wg sync.WaitGroup

	for _, nodeID := range peers {
		wg.Go(func() {
			s.requestVote(ctx, nodeID, req)
		})
	}

	wg.Wait()
}

func (s *Server) requestVote(ctx context.Context, nodeID NodeID, req *raftv1.RequestVoteRequest) {
	resp, err := s.transport.RequestVote(ctx, nodeID, req)
	if err != nil {
		return
	}

	s.mu.Lock()
	s.node.HandleVoteResponse(resp)
	s.persistOrLog()
	s.mu.Unlock()
}

func (s *Server) runHeartbeat(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.sendHeartbeats(ctx)
		case <-ctx.Done():
			return
		}
	}
}

func (s *Server) sendHeartbeats(ctx context.Context) {
	s.mu.Lock()

	if s.node.state != Leader {
		s.mu.Unlock()
		return
	}

	req := s.node.Heartbeat()
	peers := slices.Clone(s.node.peers)

	s.mu.Unlock()

	for _, nodeID := range peers {
		go s.sendHeartbeat(ctx, nodeID, req)
	}
}

func (s *Server) sendHeartbeat(ctx context.Context, nodeID NodeID, req *raftv1.HeartbeatRequest) {
	resp, err := s.transport.Heartbeat(ctx, nodeID, req)
	if err != nil {
		return
	}

	s.mu.Lock()
	s.node.HandleHeartbeatResponse(resp)
	s.persistOrLog()
	s.mu.Unlock()
}
