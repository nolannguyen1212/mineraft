package raft

import (
	raftv1 "github.com/nolannguyen1212/mineraft/proto/raft/v1"
)

func (n *Node) Heartbeat() *raftv1.HeartbeatRequest {
	return &raftv1.HeartbeatRequest{
		Term:     n.term,
		LeaderId: n.id,
	}
}

func (n *Node) HandleHeartbeat(req *raftv1.HeartbeatRequest) *raftv1.HeartbeatResponse {
	n.observeTerm(req.GetTerm())

	if req.GetTerm() == n.term {
		n.becomeFollower()
	}

	return &raftv1.HeartbeatResponse{
		Term: n.term,
	}
}

func (n *Node) HandleHeartbeatResponse(resp *raftv1.HeartbeatResponse) {
	n.observeTerm(resp.GetTerm())
}
