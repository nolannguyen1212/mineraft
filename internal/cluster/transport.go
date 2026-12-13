package cluster

import (
	"context"
	"time"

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
	server, err := t.deliver(KindVote, nodeID, req.GetTerm())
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

	if err := t.answer(kind, nodeID, resp.GetTerm()); err != nil {
		return nil, err
	}

	return resp, nil
}

func (t *transport) Heartbeat(
	_ context.Context,
	nodeID raft.NodeID,
	req *raftv1.HeartbeatRequest,
) (*raftv1.HeartbeatResponse, error) {
	server, err := t.deliver(KindHeartbeat, nodeID, req.GetTerm())
	if err != nil {
		return nil, err
	}

	resp, err := server.HandleHeartbeat(req)
	if err != nil {
		return nil, err
	}

	if err := t.answer(KindHeartbeatReply, nodeID, resp.GetTerm()); err != nil {
		return nil, err
	}

	return resp, nil
}

func (t *transport) deliver(kind string, to raft.NodeID, term int64) (*raft.Server, error) {
	_, err := t.cluster.route(t.ctx, t.from, to)

	t.cluster.events.add(Message{
		Kind: kind,
		From: t.from,
		To:   to,
		Term: term,
		Lost: err != nil,
	})

	if err != nil {
		return nil, err
	}

	if err := t.travel(); err != nil {
		return nil, err
	}

	return t.cluster.route(t.ctx, t.from, to)
}

func (t *transport) answer(kind string, to raft.NodeID, term int64) error {
	t.cluster.events.add(Message{
		Kind: kind,
		From: to,
		To:   t.from,
		Term: term,
	})

	return t.travel()
}

func (t *transport) travel() error {
	timer := time.NewTimer(t.cluster.latency)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-t.ctx.Done():
		return raft.ErrUnreachable
	}
}
