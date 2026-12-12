package raft

import (
	"testing"

	"google.golang.org/protobuf/proto"

	raftv1 "github.com/nolannguyen1212/mineraft/proto/raft/v1"
)

func newNodeWithLog(t *testing.T, terms ...int64) *Node {
	t.Helper()

	node := NewNode("a", []NodeID{"b", "c"})
	node.log = newLogWithTerms(t, terms...)

	return node
}

func TestQuorum(t *testing.T) {
	tests := []struct {
		peers int
		want  int64
	}{
		{
			peers: 0,
			want:  1,
		},
		{
			peers: 1,
			want:  2,
		},
		{
			peers: 2,
			want:  2,
		},
		{
			peers: 3,
			want:  3,
		},
		{
			peers: 4,
			want:  3,
		},
	}

	for _, tt := range tests {
		node := NewNode("a", make([]NodeID, tt.peers))

		if got := node.quorum(); got != tt.want {
			t.Fatalf("quorum with %d peers = %d, want %d", tt.peers, got, tt.want)
		}
	}
}

func TestStartElectionSingleNodeBecomesLeader(t *testing.T) {
	node := NewNode("a", nil)

	node.StartElection()

	status := node.Status()
	if status.State != Leader {
		t.Fatalf("state = %v, want %v", status.State, Leader)
	}
	if status.Term != 1 {
		t.Fatalf("term = %d, want 1", status.Term)
	}
}

func TestStartElectionBuildsVoteRequest(t *testing.T) {
	node := newNodeWithLog(t, 1, 2)

	req := node.StartElection()

	want := &raftv1.RequestVoteRequest{
		Term:         1,
		CandidateId:  "a",
		LastLogIndex: 2,
		LastLogTerm:  2,
	}
	if !proto.Equal(req, want) {
		t.Fatalf("request = %+v, want %+v", req, want)
	}
	if got := node.Status().State; got != Candidate {
		t.Fatalf("state = %v, want %v", got, Candidate)
	}
}

func TestStartElectionIncrementsTermEachTime(t *testing.T) {
	node := newNodeWithLog(t)

	node.StartElection()
	req := node.StartElection()

	if req.Term != 2 {
		t.Fatalf("term = %d, want 2", req.Term)
	}
}

func TestHandleVoteRequest(t *testing.T) {
	tests := []struct {
		name         string
		state        NodeState
		term         int64
		votedFor     NodeID
		logTerms     []int64
		req          *raftv1.RequestVoteRequest
		wantGranted  bool
		wantTerm     int64
		wantVotedFor NodeID
		wantState    NodeState
	}{
		{
			name:     "grants first vote",
			state:    Follower,
			term:     0,
			votedFor: NilNodeID,
			req: &raftv1.RequestVoteRequest{
				Term:        1,
				CandidateId: "b",
			},
			wantGranted:  true,
			wantTerm:     1,
			wantVotedFor: "b",
			wantState:    Follower,
		},
		{
			name:     "grants vote in same term when not voted yet",
			state:    Follower,
			term:     1,
			votedFor: NilNodeID,
			req: &raftv1.RequestVoteRequest{
				Term:        1,
				CandidateId: "b",
			},
			wantGranted:  true,
			wantTerm:     1,
			wantVotedFor: "b",
			wantState:    Follower,
		},
		{
			name:     "rejects lower term",
			state:    Follower,
			term:     3,
			votedFor: NilNodeID,
			req: &raftv1.RequestVoteRequest{
				Term:        2,
				CandidateId: "b",
			},
			wantGranted:  false,
			wantTerm:     3,
			wantVotedFor: NilNodeID,
			wantState:    Follower,
		},
		{
			name:     "rejects when already voted for another candidate",
			state:    Follower,
			term:     1,
			votedFor: "c",
			req: &raftv1.RequestVoteRequest{
				Term:        1,
				CandidateId: "b",
			},
			wantGranted:  false,
			wantTerm:     1,
			wantVotedFor: "c",
			wantState:    Follower,
		},
		{
			name:     "grants again to the same candidate",
			state:    Follower,
			term:     1,
			votedFor: "b",
			req: &raftv1.RequestVoteRequest{
				Term:        1,
				CandidateId: "b",
			},
			wantGranted:  true,
			wantTerm:     1,
			wantVotedFor: "b",
			wantState:    Follower,
		},
		{
			name:     "higher term resets previous vote",
			state:    Follower,
			term:     1,
			votedFor: "c",
			req: &raftv1.RequestVoteRequest{
				Term:        2,
				CandidateId: "b",
			},
			wantGranted:  true,
			wantTerm:     2,
			wantVotedFor: "b",
			wantState:    Follower,
		},
		{
			name:     "rejects candidate with older last log term",
			state:    Follower,
			term:     0,
			votedFor: NilNodeID,
			logTerms: []int64{2},
			req: &raftv1.RequestVoteRequest{
				Term:         3,
				CandidateId:  "b",
				LastLogIndex: 5,
				LastLogTerm:  1,
			},
			wantGranted:  false,
			wantTerm:     3,
			wantVotedFor: NilNodeID,
			wantState:    Follower,
		},
		{
			name:     "rejects candidate with shorter log in same last term",
			state:    Follower,
			term:     0,
			votedFor: NilNodeID,
			logTerms: []int64{1, 1},
			req: &raftv1.RequestVoteRequest{
				Term:         1,
				CandidateId:  "b",
				LastLogIndex: 1,
				LastLogTerm:  1,
			},
			wantGranted:  false,
			wantTerm:     1,
			wantVotedFor: NilNodeID,
			wantState:    Follower,
		},
		{
			name:     "grants candidate with newer last log term",
			state:    Follower,
			term:     0,
			votedFor: NilNodeID,
			logTerms: []int64{1, 1, 1},
			req: &raftv1.RequestVoteRequest{
				Term:         1,
				CandidateId:  "b",
				LastLogIndex: 1,
				LastLogTerm:  2,
			},
			wantGranted:  true,
			wantTerm:     1,
			wantVotedFor: "b",
			wantState:    Follower,
		},
		{
			name:     "leader steps down on higher term even when log is stale",
			state:    Leader,
			term:     2,
			votedFor: "a",
			logTerms: []int64{2, 2},
			req: &raftv1.RequestVoteRequest{
				Term:         3,
				CandidateId:  "b",
				LastLogIndex: 1,
				LastLogTerm:  1,
			},
			wantGranted:  false,
			wantTerm:     3,
			wantVotedFor: NilNodeID,
			wantState:    Follower,
		},
		{
			name:     "candidate rejects competing candidate in same term",
			state:    Candidate,
			term:     1,
			votedFor: "a",
			req: &raftv1.RequestVoteRequest{
				Term:        1,
				CandidateId: "b",
			},
			wantGranted:  false,
			wantTerm:     1,
			wantVotedFor: "a",
			wantState:    Candidate,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := newNodeWithLog(t, tt.logTerms...)
			node.state = tt.state
			node.term = tt.term
			node.votedFor = tt.votedFor

			resp := node.HandleVoteRequest(tt.req)

			if resp.GetVoteGranted() != tt.wantGranted {
				t.Fatalf("granted = %v, want %v", resp.GetVoteGranted(), tt.wantGranted)
			}
			if resp.GetTerm() != tt.wantTerm {
				t.Fatalf("response term = %d, want %d", resp.GetTerm(), tt.wantTerm)
			}
			if resp.GetVoterId() != "a" {
				t.Fatalf("voter = %q, want %q", resp.GetVoterId(), "a")
			}
			if node.votedFor != tt.wantVotedFor {
				t.Fatalf("votedFor = %q, want %q", node.votedFor, tt.wantVotedFor)
			}
			if node.state != tt.wantState {
				t.Fatalf("state = %v, want %v", node.state, tt.wantState)
			}
		})
	}
}

func TestHandleVoteResponse(t *testing.T) {
	tests := []struct {
		name      string
		peers     []NodeID
		responses []*raftv1.RequestVoteResponse
		wantState NodeState
		wantTerm  int64
	}{
		{
			name:  "three nodes reach quorum with one vote",
			peers: []NodeID{"b", "c"},
			responses: []*raftv1.RequestVoteResponse{
				{
					Term:        1,
					VoterId:     "b",
					VoteGranted: true,
				},
			},
			wantState: Leader,
			wantTerm:  1,
		},
		{
			name:  "rejected vote is ignored",
			peers: []NodeID{"b", "c"},
			responses: []*raftv1.RequestVoteResponse{
				{
					Term:        1,
					VoterId:     "b",
					VoteGranted: false,
				},
			},
			wantState: Candidate,
			wantTerm:  1,
		},
		{
			name:  "five nodes need more than one vote",
			peers: []NodeID{"b", "c", "d", "e"},
			responses: []*raftv1.RequestVoteResponse{
				{
					Term:        1,
					VoterId:     "b",
					VoteGranted: true,
				},
			},
			wantState: Candidate,
			wantTerm:  1,
		},
		{
			name:  "five nodes reach quorum with two votes",
			peers: []NodeID{"b", "c", "d", "e"},
			responses: []*raftv1.RequestVoteResponse{
				{
					Term:        1,
					VoterId:     "b",
					VoteGranted: true,
				},
				{
					Term:        1,
					VoterId:     "c",
					VoteGranted: true,
				},
			},
			wantState: Leader,
			wantTerm:  1,
		},
		{
			name:  "duplicate voter is counted once",
			peers: []NodeID{"b", "c", "d", "e"},
			responses: []*raftv1.RequestVoteResponse{
				{
					Term:        1,
					VoterId:     "b",
					VoteGranted: true,
				},
				{
					Term:        1,
					VoterId:     "b",
					VoteGranted: true,
				},
			},
			wantState: Candidate,
			wantTerm:  1,
		},
		{
			name:  "stale term response is ignored",
			peers: []NodeID{"b", "c"},
			responses: []*raftv1.RequestVoteResponse{
				{
					Term:        0,
					VoterId:     "b",
					VoteGranted: true,
				},
			},
			wantState: Candidate,
			wantTerm:  1,
		},
		{
			name:  "higher term rejection makes candidate step down",
			peers: []NodeID{"b", "c"},
			responses: []*raftv1.RequestVoteResponse{
				{
					Term:        2,
					VoterId:     "b",
					VoteGranted: false,
				},
			},
			wantState: Follower,
			wantTerm:  2,
		},
		{
			name:  "higher term granted response still makes candidate step down",
			peers: []NodeID{"b", "c"},
			responses: []*raftv1.RequestVoteResponse{
				{
					Term:        2,
					VoterId:     "b",
					VoteGranted: true,
				},
			},
			wantState: Follower,
			wantTerm:  2,
		},
		{
			name:  "unknown voter is ignored",
			peers: []NodeID{"b", "c"},
			responses: []*raftv1.RequestVoteResponse{
				{
					Term:        1,
					VoterId:     "x",
					VoteGranted: true,
				},
			},
			wantState: Candidate,
			wantTerm:  1,
		},
		{
			name:  "late vote after becoming leader is ignored",
			peers: []NodeID{"b", "c"},
			responses: []*raftv1.RequestVoteResponse{
				{
					Term:        1,
					VoterId:     "b",
					VoteGranted: true,
				},
				{
					Term:        1,
					VoterId:     "c",
					VoteGranted: true,
				},
			},
			wantState: Leader,
			wantTerm:  1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := NewNode("a", tt.peers)
			node.StartElection()

			for _, resp := range tt.responses {
				node.HandleVoteResponse(resp)
			}

			status := node.Status()
			if status.State != tt.wantState {
				t.Fatalf("state = %v, want %v", status.State, tt.wantState)
			}
			if status.Term != tt.wantTerm {
				t.Fatalf("term = %d, want %d", status.Term, tt.wantTerm)
			}
		})
	}
}

func TestHandleVoteResponseIgnoredWhenNotCandidate(t *testing.T) {
	node := NewNode("a", []NodeID{"b", "c"})

	node.HandleVoteResponse(&raftv1.RequestVoteResponse{
		Term:        0,
		VoterId:     "b",
		VoteGranted: true,
	})

	if got := node.Status().State; got != Follower {
		t.Fatalf("state = %v, want %v", got, Follower)
	}
}
