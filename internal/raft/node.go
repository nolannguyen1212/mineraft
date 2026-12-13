package raft

import (
	"slices"

	"github.com/google/uuid"
)

type NodeID = string

const NilNodeID NodeID = ""

type Node struct {
	id    NodeID
	peers []NodeID

	term          int64
	state         NodeState
	votedFor      NodeID
	votesReceived map[NodeID]bool
}

func NewNode(id NodeID, peers []NodeID) *Node {
	if id == NilNodeID {
		id = uuid.NewString()
	}

	return &Node{
		id:    id,
		peers: slices.Clone(peers),
		state: Follower,
	}
}

func (n *Node) addPeer(id NodeID) {
	if id == n.id || slices.Contains(n.peers, id) {
		return
	}

	n.peers = append(n.peers, id)
}

type Status struct {
	ID    NodeID
	Term  int64
	State NodeState
}

func (n *Node) Status() Status {
	return Status{
		ID:    n.id,
		Term:  n.term,
		State: n.state,
	}
}
