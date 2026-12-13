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
