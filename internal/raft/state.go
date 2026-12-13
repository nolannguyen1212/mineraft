package raft

import "log/slog"

type NodeState int

const (
	Follower NodeState = iota
	Candidate
	Leader
)

func (s NodeState) String() string {
	switch s {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "unknown"
	}
}

func (n *Node) observeTerm(term int64) {
	if term > n.term {
		n.term = term
		n.votedFor = NilNodeID
		n.becomeFollower()
	}
}

func (n *Node) becomeFollower() {
	changed := n.state != Follower

	n.state = Follower

	if changed {
		slog.Info("became follower", "id", n.id, "term", n.term)
		n.notify()
	}
}

func (n *Node) becomeCandidate() {
	n.term++
	n.state = Candidate
	n.votedFor = n.id
	n.votesReceived = map[NodeID]bool{n.id: true}

	slog.Info("became candidate", "id", n.id, "term", n.term)
	n.notify()
}

func (n *Node) becomeLeader() {
	n.state = Leader

	slog.Info("became leader", "id", n.id, "term", n.term)
	n.notify()
}
