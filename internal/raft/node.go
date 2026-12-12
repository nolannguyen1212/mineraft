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

	log         *RaftLog
	commitIndex int64
	nextIndex   map[NodeID]int64
	matchIndex  map[NodeID]int64
}

func NewNode(id NodeID, peers []NodeID) *Node {
	if id == NilNodeID {
		id = uuid.NewString()
	}

	return &Node{
		id:    id,
		peers: slices.Clone(peers),
		state: Follower,
		log:   NewRaftLog(),
	}
}

type Status struct {
	ID          NodeID
	Term        int64
	State       NodeState
	LastIndex   int64
	CommitIndex int64
}

func (n *Node) Status() Status {
	return Status{
		ID:          n.id,
		Term:        n.term,
		State:       n.state,
		LastIndex:   n.log.Last().index,
		CommitIndex: n.commitIndex,
	}
}
