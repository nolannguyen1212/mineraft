package raft

import (
	"slices"

	raftv1 "github.com/nolannguyen1212/mineraft/proto/raft/v1"
)

func (n *Node) StartElection() *raftv1.RequestVoteRequest {
	n.becomeCandidate()
	n.becomeLeaderIfQuorum()

	last := n.log.Last()

	return &raftv1.RequestVoteRequest{
		Term:         n.term,
		CandidateId:  n.id,
		LastLogIndex: last.index,
		LastLogTerm:  last.term,
	}
}

func (n *Node) HandleVoteRequest(req *raftv1.RequestVoteRequest) *raftv1.RequestVoteResponse {
	n.observeTerm(req.GetTerm())

	granted := n.canGrantVote(req)

	if granted {
		n.votedFor = req.GetCandidateId()
	}

	return &raftv1.RequestVoteResponse{
		Term:        n.term,
		VoterId:     n.id,
		VoteGranted: granted,
	}
}

func (n *Node) HandleVoteResponse(resp *raftv1.RequestVoteResponse) {
	n.observeTerm(resp.GetTerm())

	if n.state != Candidate {
		return
	}

	if resp.GetTerm() != n.term {
		return
	}

	if !resp.GetVoteGranted() {
		return
	}

	if !slices.Contains(n.peers, resp.GetVoterId()) {
		return
	}

	n.votesReceived[resp.GetVoterId()] = true
	n.becomeLeaderIfQuorum()
}

func (n *Node) canGrantVote(req *raftv1.RequestVoteRequest) bool {
	if n.term != req.GetTerm() {
		return false
	}

	if n.votedFor != NilNodeID && n.votedFor != req.GetCandidateId() {
		return false
	}

	return n.log.IsUpToDate(req.GetLastLogTerm(), req.GetLastLogIndex())
}

func (n *Node) becomeLeaderIfQuorum() {
	if int64(len(n.votesReceived)) >= n.quorum() {
		n.becomeLeader()
	}
}

func (n *Node) quorum() int64 {
	clusterSize := int64(len(n.peers)) + 1
	return clusterSize/2 + 1
}
