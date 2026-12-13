package raft

import "testing"

func TestNewNodeGeneratesIDWhenEmpty(t *testing.T) {
	node := NewNode(NilNodeID, nil)

	if node.id == NilNodeID {
		t.Fatal("id is empty, want generated id")
	}
}

func TestNewNodeKeepsGivenID(t *testing.T) {
	node := NewNode("a", nil)

	if node.id != "a" {
		t.Fatalf("id = %q, want %q", node.id, "a")
	}
}

func TestAddPeerChangesQuorum(t *testing.T) {
	node := NewNode("a", []NodeID{"b", "c"})

	node.addPeer("d")

	if got := len(node.peers); got != 3 {
		t.Fatalf("peers = %d, want 3", got)
	}
	if got := node.quorum(); got != 3 {
		t.Fatalf("quorum = %d, want 3 for a cluster of 4", got)
	}
}

func TestAddPeerIgnoresSelfAndDuplicates(t *testing.T) {
	node := NewNode("a", []NodeID{"b", "c"})

	node.addPeer("a")
	node.addPeer("b")

	if got := len(node.peers); got != 2 {
		t.Fatalf("peers = %d, want 2", got)
	}
}

func TestObserverSeesEveryRoleChange(t *testing.T) {
	type change struct {
		state NodeState
		term  int64
	}

	var changes []change

	node := NewNode("a", []NodeID{"b", "c"})
	node.SetObserver(func(state NodeState, term int64) {
		changes = append(changes, change{state: state, term: term})
	})

	node.becomeFollower()
	node.becomeCandidate()
	node.becomeLeader()
	node.observeTerm(5)
	node.becomeFollower()

	want := []change{
		{state: Candidate, term: 1},
		{state: Leader, term: 1},
		{state: Follower, term: 5},
	}

	if len(changes) != len(want) {
		t.Fatalf("changes = %+v, want %+v", changes, want)
	}

	for i := range want {
		if changes[i] != want[i] {
			t.Fatalf("change %d = %+v, want %+v", i, changes[i], want[i])
		}
	}
}
