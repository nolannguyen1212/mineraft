package raft

import (
	"testing"

	raftv1 "github.com/nolannguyen1212/mineraft/proto/raft/v1"
)

func TestHeartbeat(t *testing.T) {
	node := NewNode("a", []NodeID{"b", "c"})
	node.state = Leader
	node.term = 3

	req := node.Heartbeat()

	if req.GetTerm() != 3 {
		t.Fatalf("term = %d, want 3", req.GetTerm())
	}
	if req.GetLeaderId() != "a" {
		t.Fatalf("leader id = %q, want %q", req.GetLeaderId(), "a")
	}
}

func TestHandleHeartbeat(t *testing.T) {
	tests := []struct {
		name         string
		state        NodeState
		term         int64
		votedFor     NodeID
		reqTerm      int64
		wantTerm     int64
		wantState    NodeState
		wantVotedFor NodeID
	}{
		{
			name:         "higher term is adopted",
			state:        Follower,
			term:         0,
			votedFor:     NilNodeID,
			reqTerm:      1,
			wantTerm:     1,
			wantState:    Follower,
			wantVotedFor: NilNodeID,
		},
		{
			name:         "same term keeps follower",
			state:        Follower,
			term:         1,
			votedFor:     "b",
			reqTerm:      1,
			wantTerm:     1,
			wantState:    Follower,
			wantVotedFor: "b",
		},
		{
			name:         "lower term is rejected",
			state:        Leader,
			term:         3,
			votedFor:     "a",
			reqTerm:      2,
			wantTerm:     3,
			wantState:    Leader,
			wantVotedFor: "a",
		},
		{
			name:         "higher term makes leader step down and resets vote",
			state:        Leader,
			term:         2,
			votedFor:     "a",
			reqTerm:      3,
			wantTerm:     3,
			wantState:    Follower,
			wantVotedFor: NilNodeID,
		},
		{
			name:         "candidate steps down on same term",
			state:        Candidate,
			term:         1,
			votedFor:     "a",
			reqTerm:      1,
			wantTerm:     1,
			wantState:    Follower,
			wantVotedFor: "a",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := NewNode("a", []NodeID{"b", "c"})
			node.state = tt.state
			node.term = tt.term
			node.votedFor = tt.votedFor

			resp := node.HandleHeartbeat(&raftv1.HeartbeatRequest{
				Term:     tt.reqTerm,
				LeaderId: "b",
			})

			if resp.GetTerm() != tt.wantTerm {
				t.Fatalf("response term = %d, want %d", resp.GetTerm(), tt.wantTerm)
			}
			if node.state != tt.wantState {
				t.Fatalf("state = %v, want %v", node.state, tt.wantState)
			}
			if node.votedFor != tt.wantVotedFor {
				t.Fatalf("votedFor = %q, want %q", node.votedFor, tt.wantVotedFor)
			}
		})
	}
}

func TestHandleHeartbeatResponse(t *testing.T) {
	tests := []struct {
		name      string
		respTerm  int64
		wantState NodeState
		wantTerm  int64
	}{
		{
			name:      "same term keeps leader",
			respTerm:  2,
			wantState: Leader,
			wantTerm:  2,
		},
		{
			name:      "higher term makes leader step down",
			respTerm:  3,
			wantState: Follower,
			wantTerm:  3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := NewNode("a", []NodeID{"b", "c"})
			node.state = Leader
			node.term = 2

			node.HandleHeartbeatResponse(&raftv1.HeartbeatResponse{Term: tt.respTerm})

			if node.state != tt.wantState {
				t.Fatalf("state = %v, want %v", node.state, tt.wantState)
			}
			if node.term != tt.wantTerm {
				t.Fatalf("term = %d, want %d", node.term, tt.wantTerm)
			}
		})
	}
}
