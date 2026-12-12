package raft

type PersistentState struct {
	Term     int64
	VotedFor NodeID
}

type Store interface {
	Load() (PersistentState, error)
	Save(state PersistentState) error
}

func (n *Node) Restore(state PersistentState) {
	n.term = state.Term
	n.votedFor = state.VotedFor
}

func (n *Node) persistentState() PersistentState {
	return PersistentState{
		Term:     n.term,
		VotedFor: n.votedFor,
	}
}
