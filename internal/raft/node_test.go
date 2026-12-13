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
