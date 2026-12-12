package raft

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	raftv1 "github.com/nolannguyen1212/mineraft/proto/raft/v1"
)

func TestNodeStateString(t *testing.T) {
	tests := []struct {
		state NodeState
		want  string
	}{
		{
			state: Follower,
			want:  "follower",
		},
		{
			state: Candidate,
			want:  "candidate",
		},
		{
			state: Leader,
			want:  "leader",
		},
		{
			state: NodeState(99),
			want:  "unknown",
		},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			if got := tt.state.String(); got != tt.want {
				t.Fatalf("String() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestObserveTerm(t *testing.T) {
	tests := []struct {
		name         string
		state        NodeState
		term         int64
		votedFor     NodeID
		observed     int64
		wantState    NodeState
		wantTerm     int64
		wantVotedFor NodeID
	}{
		{
			name:         "higher term turns candidate into follower",
			state:        Candidate,
			term:         2,
			votedFor:     "a",
			observed:     3,
			wantState:    Follower,
			wantTerm:     3,
			wantVotedFor: NilNodeID,
		},
		{
			name:         "higher term turns leader into follower",
			state:        Leader,
			term:         2,
			votedFor:     "a",
			observed:     5,
			wantState:    Follower,
			wantTerm:     5,
			wantVotedFor: NilNodeID,
		},
		{
			name:         "equal term changes nothing",
			state:        Candidate,
			term:         2,
			votedFor:     "a",
			observed:     2,
			wantState:    Candidate,
			wantTerm:     2,
			wantVotedFor: "a",
		},
		{
			name:         "lower term changes nothing",
			state:        Leader,
			term:         3,
			votedFor:     "a",
			observed:     1,
			wantState:    Leader,
			wantTerm:     3,
			wantVotedFor: "a",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := NewNode("a", nil)
			node.state = tt.state
			node.term = tt.term
			node.votedFor = tt.votedFor

			node.observeTerm(tt.observed)

			if node.state != tt.wantState {
				t.Fatalf("state = %v, want %v", node.state, tt.wantState)
			}
			if node.term != tt.wantTerm {
				t.Fatalf("term = %d, want %d", node.term, tt.wantTerm)
			}
			if node.votedFor != tt.wantVotedFor {
				t.Fatalf("votedFor = %q, want %q", node.votedFor, tt.wantVotedFor)
			}
		})
	}
}

func TestBecomeCandidate(t *testing.T) {
	node := NewNode("a", []NodeID{"b", "c"})
	node.term = 4

	node.becomeCandidate()

	if node.state != Candidate {
		t.Fatalf("state = %v, want %v", node.state, Candidate)
	}
	if node.term != 5 {
		t.Fatalf("term = %d, want 5", node.term)
	}
	if node.votedFor != "a" {
		t.Fatalf("votedFor = %q, want %q", node.votedFor, "a")
	}
	if len(node.votesReceived) != 1 || !node.votesReceived["a"] {
		t.Fatalf("votesReceived = %v, want only self vote", node.votesReceived)
	}
}

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()

	var buf bytes.Buffer

	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() {
		slog.SetDefault(previous)
	})

	return &buf
}

func TestRoleChangesAreLogged(t *testing.T) {
	logs := captureLogs(t)
	node := NewNode("a", []NodeID{"b", "c"})

	node.becomeCandidate()
	node.becomeLeader()
	node.becomeFollower()

	for _, want := range []string{"became candidate", "became leader", "became follower"} {
		if !strings.Contains(logs.String(), want) {
			t.Fatalf("logs = %q, want %q", logs.String(), want)
		}
	}
}

func TestStayingFollowerIsNotLogged(t *testing.T) {
	logs := captureLogs(t)
	node := NewNode("a", []NodeID{"b", "c"})

	node.becomeFollower()
	node.becomeFollower()

	if logs.Len() != 0 {
		t.Fatalf("logs = %q, want none", logs.String())
	}
}

func TestGrantedVoteIsLogged(t *testing.T) {
	logs := captureLogs(t)
	node := NewNode("a", []NodeID{"b", "c"})

	node.HandleVoteRequest(&raftv1.RequestVoteRequest{
		Term:        1,
		CandidateId: "b",
	})

	if !strings.Contains(logs.String(), "granted vote") {
		t.Fatalf("logs = %q, want %q", logs.String(), "granted vote")
	}
}
