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
	if err != nil {
		return nil, err
	}

	return server.HandleVoteRequest(req)
}

func (t *transport) Heartbeat(
	_ context.Context,
	nodeID raft.NodeID,
	req *raftv1.HeartbeatRequest,
) (*raftv1.HeartbeatResponse, error) {
	server, err := t.cluster.route(t.ctx, t.from, nodeID)
	if err != nil {
		return nil, err
	}

	return server.HandleHeartbeat(req)
}
