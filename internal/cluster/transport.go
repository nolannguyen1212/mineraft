package cluster

import (
	"context"

	"github.com/nolannguyen1212/mineraft/internal/raft"
	raftv1 "github.com/nolannguyen1212/mineraft/proto/raft/v1"
)

type transport struct {
	ctx     context.Context
	from    raft.NodeID
	cluster *Cluster
}

func (t *transport) RequestVote(
	_ context.Context,
	nodeID raft.NodeID,
	req *raftv1.RequestVoteRequest,
) (*raftv1.RequestVoteResponse, error) {
	server, err := t.cluster.route(t.ctx, t.from, nodeID)

	t.cluster.events.add(Message{
		Kind: KindVote,
		From: t.from,
		To:   nodeID,
		Term: req.GetTerm(),
		Lost: err != nil,
	})

	if err != nil {
		return nil, err
	}

	resp, err := server.HandleVoteRequest(req)
	if err != nil {
		return nil, err
	}

	kind := KindVoteDenied
	if resp.GetVoteGranted() {
		kind = KindVoteGranted
	}

	t.cluster.events.add(Message{
		Kind: kind,
		From: nodeID,
		To:   t.from,
		Term: resp.GetTerm(),
	})

	return resp, nil
}

func (t *transport) Heartbeat(
	_ context.Context,
	nodeID raft.NodeID,
	req *raftv1.HeartbeatRequest,
) (*raftv1.HeartbeatResponse, error) {
	server, err := t.cluster.route(t.ctx, t.from, nodeID)

	t.cluster.events.add(Message{
		Kind: KindHeartbeat,
		From: t.from,
		To:   nodeID,
		Term: req.GetTerm(),
		Lost: err != nil,
	})

	if err != nil {
		return nil, err
	}

	return server.HandleHeartbeat(req)
}
