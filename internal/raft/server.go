package raft

import (
	"context"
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
	cfg       Config

	resetElection chan struct{}
}

func NewServer(node *Node, transport Transport, cfg Config) *Server {
	return &Server{
		node:          node,
		transport:     transport,
		cfg:           cfg,
		resetElection: make(chan struct{}, 1),
	}
}

func (s *Server) Start(ctx context.Context) {
	go s.runElection(ctx)
	go s.runHeartbeat(ctx)
}

func (s *Server) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.node.Status()
}

func (s *Server) HandleVoteRequest(req *raftv1.RequestVoteRequest) *raftv1.RequestVoteResponse {
	s.mu.Lock()
	defer s.mu.Unlock()

	resp := s.node.HandleVoteRequest(req)
	if resp.GetVoteGranted() {
		s.restartElectionTimer()
	}

	return resp
}

func (s *Server) HandleHeartbeat(req *raftv1.HeartbeatRequest) *raftv1.HeartbeatResponse {
	s.mu.Lock()
	defer s.mu.Unlock()

	resp := s.node.HandleHeartbeat(req)
	if resp.GetTerm() == req.GetTerm() {
		s.restartElectionTimer()
	}

	return resp
}

func (s *Server) restartElectionTimer() {
	select {
	case s.resetElection <- struct{}{}:
	default:
	}
}

func (s *Server) runElection(ctx context.Context) {
	for {
		select {
		case <-time.After(s.randomTimeout()):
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
	peers := slices.Clone(s.node.peers)

	s.mu.Unlock()

	for _, nodeID := range peers {
		resp, err := s.transport.RequestVote(ctx, nodeID, req)
		if err != nil {
			continue
		}

		s.mu.Lock()
		s.node.HandleVoteResponse(resp)
		s.mu.Unlock()
	}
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
	s.mu.Unlock()
}
