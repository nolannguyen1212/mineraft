package raft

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
	n.state = Follower
}

func (n *Node) becomeCandidate() {
	n.term++
	n.state = Candidate
	n.votedFor = n.id
	n.votesReceived = map[NodeID]bool{n.id: true}
}

func (n *Node) becomeLeader() {
	n.state = Leader

	next := n.log.Last().index + 1
	n.nextIndex = make(map[NodeID]int64, len(n.peers))
	n.matchIndex = make(map[NodeID]int64, len(n.peers))

	for _, peer := range n.peers {
		n.nextIndex[peer] = next
		n.matchIndex[peer] = 0
	}

	n.log.AppendCommand(n.term, nil)
	n.advanceCommitIndex()
}
