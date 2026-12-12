package raft

import (
	"errors"
	"slices"
	"testing"

	raftv1 "github.com/nolannguyen1212/mineraft/proto/raft/v1"
)

func protoEntry(index, term int64) *raftv1.LogEntry {
	return &raftv1.LogEntry{
		Index:   index,
		Term:    term,
		Command: []byte{byte(index)},
	}
}

func logTerms(node *Node) []int64 {
	terms := make([]int64, 0, len(node.log.entries)-1)

	for _, entry := range node.log.entries[1:] {
		terms = append(terms, entry.term)
	}

	return terms
}

func TestAppendEntriesForBuildsRequestFromNextIndex(t *testing.T) {
	node := newNodeWithLog(t, 1, 1, 2)
	node.term = 2
	node.becomeLeader()
	node.commitIndex = 1
	node.nextIndex["b"] = 2

	req := node.AppendEntriesFor("b")

	if req.GetTerm() != 2 {
		t.Fatalf("term = %d, want 2", req.GetTerm())
	}
	if req.GetLeaderId() != "a" {
		t.Fatalf("leader id = %q, want %q", req.GetLeaderId(), "a")
	}
	if req.GetPrevLogIndex() != 1 {
		t.Fatalf("prev log index = %d, want 1", req.GetPrevLogIndex())
	}
	if req.GetPrevLogTerm() != 1 {
		t.Fatalf("prev log term = %d, want 1", req.GetPrevLogTerm())
	}
	if len(req.GetEntries()) != 3 {
		t.Fatalf("entries = %d, want 3", len(req.GetEntries()))
	}
	if req.GetLeaderCommit() != 1 {
		t.Fatalf("leader commit = %d, want 1", req.GetLeaderCommit())
	}
}

func TestAppendEntriesForCaughtUpPeerSendsNoEntries(t *testing.T) {
	node := newNodeWithLog(t, 1, 1)
	node.term = 1
	node.becomeLeader()
	node.nextIndex["b"] = node.log.Last().index + 1

	req := node.AppendEntriesFor("b")

	if req.GetPrevLogIndex() != 3 {
		t.Fatalf("prev log index = %d, want 3", req.GetPrevLogIndex())
	}
	if len(req.GetEntries()) != 0 {
		t.Fatalf("entries = %d, want 0", len(req.GetEntries()))
	}
}

func TestHandleAppendEntries(t *testing.T) {
	tests := []struct {
		name            string
		state           NodeState
		term            int64
		logTerms        []int64
		commitIndex     int64
		req             *raftv1.AppendEntriesRequest
		wantSuccess     bool
		wantTerm        int64
		wantState       NodeState
		wantLogTerms    []int64
		wantCommitIndex int64
	}{
		{
			name:     "lower term is rejected",
			state:    Follower,
			term:     3,
			logTerms: []int64{1},
			req: &raftv1.AppendEntriesRequest{
				Term:     2,
				LeaderId: "b",
			},
			wantSuccess:  false,
			wantTerm:     3,
			wantState:    Follower,
			wantLogTerms: []int64{1},
		},
		{
			name:     "higher term makes leader step down",
			state:    Leader,
			term:     2,
			logTerms: nil,
			req: &raftv1.AppendEntriesRequest{
				Term:     3,
				LeaderId: "b",
			},
			wantSuccess:  true,
			wantTerm:     3,
			wantState:    Follower,
			wantLogTerms: []int64{},
		},
		{
			name:     "candidate steps down on same term",
			state:    Candidate,
			term:     1,
			logTerms: nil,
			req: &raftv1.AppendEntriesRequest{
				Term:     1,
				LeaderId: "b",
			},
			wantSuccess:  true,
			wantTerm:     1,
			wantState:    Follower,
			wantLogTerms: []int64{},
		},
		{
			name:     "missing previous entry is rejected",
			state:    Follower,
			term:     1,
			logTerms: []int64{1},
			req: &raftv1.AppendEntriesRequest{
				Term:         1,
				LeaderId:     "b",
				PrevLogIndex: 3,
				PrevLogTerm:  1,
				Entries:      []*raftv1.LogEntry{protoEntry(4, 1)},
			},
			wantSuccess:  false,
			wantTerm:     1,
			wantState:    Follower,
			wantLogTerms: []int64{1},
		},
		{
			name:     "previous entry with different term is rejected",
			state:    Follower,
			term:     2,
			logTerms: []int64{1, 1},
			req: &raftv1.AppendEntriesRequest{
				Term:         2,
				LeaderId:     "b",
				PrevLogIndex: 2,
				PrevLogTerm:  2,
				Entries:      []*raftv1.LogEntry{protoEntry(3, 2)},
			},
			wantSuccess:  false,
			wantTerm:     2,
			wantState:    Follower,
			wantLogTerms: []int64{1, 1},
		},
		{
			name:     "entries are appended",
			state:    Follower,
			term:     1,
			logTerms: []int64{1},
			req: &raftv1.AppendEntriesRequest{
				Term:         1,
				LeaderId:     "b",
				PrevLogIndex: 1,
				PrevLogTerm:  1,
				Entries:      []*raftv1.LogEntry{protoEntry(2, 1), protoEntry(3, 1)},
			},
			wantSuccess:  true,
			wantTerm:     1,
			wantState:    Follower,
			wantLogTerms: []int64{1, 1, 1},
		},
		{
			name:     "conflicting suffix is replaced",
			state:    Follower,
			term:     3,
			logTerms: []int64{1, 2, 2},
			req: &raftv1.AppendEntriesRequest{
				Term:         3,
				LeaderId:     "b",
				PrevLogIndex: 1,
				PrevLogTerm:  1,
				Entries:      []*raftv1.LogEntry{protoEntry(2, 3)},
			},
			wantSuccess:  true,
			wantTerm:     3,
			wantState:    Follower,
			wantLogTerms: []int64{1, 3},
		},
		{
			name:     "matching entries keep a longer suffix",
			state:    Follower,
			term:     2,
			logTerms: []int64{1, 1, 2},
			req: &raftv1.AppendEntriesRequest{
				Term:         2,
				LeaderId:     "b",
				PrevLogIndex: 0,
				PrevLogTerm:  0,
				Entries:      []*raftv1.LogEntry{protoEntry(1, 1)},
			},
			wantSuccess:  true,
			wantTerm:     2,
			wantState:    Follower,
			wantLogTerms: []int64{1, 1, 2},
		},
		{
			name:     "non contiguous entry is rejected",
			state:    Follower,
			term:     1,
			logTerms: []int64{1},
			req: &raftv1.AppendEntriesRequest{
				Term:         1,
				LeaderId:     "b",
				PrevLogIndex: 1,
				PrevLogTerm:  1,
				Entries:      []*raftv1.LogEntry{protoEntry(5, 1)},
			},
			wantSuccess:  false,
			wantTerm:     1,
			wantState:    Follower,
			wantLogTerms: []int64{1},
		},
		{
			name:     "commit index follows leader commit",
			state:    Follower,
			term:     1,
			logTerms: []int64{1, 1},
			req: &raftv1.AppendEntriesRequest{
				Term:         1,
				LeaderId:     "b",
				PrevLogIndex: 2,
				PrevLogTerm:  1,
				LeaderCommit: 2,
			},
			wantSuccess:     true,
			wantTerm:        1,
			wantState:       Follower,
			wantLogTerms:    []int64{1, 1},
			wantCommitIndex: 2,
		},
		{
			name:     "commit index is capped at last new entry",
			state:    Follower,
			term:     2,
			logTerms: []int64{1, 1, 1},
			req: &raftv1.AppendEntriesRequest{
				Term:         2,
				LeaderId:     "b",
				PrevLogIndex: 1,
				PrevLogTerm:  1,
				Entries:      []*raftv1.LogEntry{protoEntry(2, 1)},
				LeaderCommit: 3,
			},
			wantSuccess:     true,
			wantTerm:        2,
			wantState:       Follower,
			wantLogTerms:    []int64{1, 1, 1},
			wantCommitIndex: 2,
		},
		{
			name:        "commit index never moves backward",
			state:       Follower,
			term:        1,
			logTerms:    []int64{1, 1, 1},
			commitIndex: 3,
			req: &raftv1.AppendEntriesRequest{
				Term:         1,
				LeaderId:     "b",
				PrevLogIndex: 1,
				PrevLogTerm:  1,
				LeaderCommit: 1,
			},
			wantSuccess:     true,
			wantTerm:        1,
			wantState:       Follower,
			wantLogTerms:    []int64{1, 1, 1},
			wantCommitIndex: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := newNodeWithLog(t, tt.logTerms...)
			node.state = tt.state
			node.term = tt.term
			node.commitIndex = tt.commitIndex

			resp := node.HandleAppendEntries(tt.req)

			if resp.GetSuccess() != tt.wantSuccess {
				t.Fatalf("success = %v, want %v", resp.GetSuccess(), tt.wantSuccess)
			}
			if resp.GetTerm() != tt.wantTerm {
				t.Fatalf("response term = %d, want %d", resp.GetTerm(), tt.wantTerm)
			}
			if node.state != tt.wantState {
				t.Fatalf("state = %v, want %v", node.state, tt.wantState)
			}
			if got := logTerms(node); !slices.Equal(got, tt.wantLogTerms) {
				t.Fatalf("log terms = %v, want %v", got, tt.wantLogTerms)
			}
			if node.commitIndex != tt.wantCommitIndex {
				t.Fatalf("commit index = %d, want %d", node.commitIndex, tt.wantCommitIndex)
			}
		})
	}
}

func newLeaderWithLog(t *testing.T, term int64, terms ...int64) *Node {
	t.Helper()

	node := newNodeWithLog(t, terms...)
	node.term = term
	node.becomeLeader()

	return node
}

func TestBecomeLeaderAppendsNoOpAndTracksPeers(t *testing.T) {
	node := newLeaderWithLog(t, 2, 1)

	last := node.log.Last()
	if last.index != 2 {
		t.Fatalf("last index = %d, want 2", last.index)
	}
	if last.term != 2 {
		t.Fatalf("last term = %d, want 2", last.term)
	}
	if last.command != nil {
		t.Fatalf("command = %q, want nil", last.command)
	}

	for _, peer := range node.peers {
		if node.nextIndex[peer] != 2 {
			t.Fatalf("next index of %s = %d, want 2", peer, node.nextIndex[peer])
		}
		if node.matchIndex[peer] != 0 {
			t.Fatalf("match index of %s = %d, want 0", peer, node.matchIndex[peer])
		}
	}
}

func TestHandleAppendEntriesResponse(t *testing.T) {
	tests := []struct {
		name            string
		nextIndex       int64
		matchIndex      int64
		reqPrevIndex    int64
		reqEntries      int
		resp            *raftv1.AppendEntriesResponse
		wantState       NodeState
		wantNextIndex   int64
		wantMatchIndex  int64
		wantCommitIndex int64
	}{
		{
			name:         "higher term makes leader step down",
			nextIndex:    3,
			reqPrevIndex: 2,
			resp: &raftv1.AppendEntriesResponse{
				Term:    3,
				Success: false,
			},
			wantState:     Follower,
			wantNextIndex: 3,
		},
		{
			name:         "stale term is ignored",
			nextIndex:    3,
			reqPrevIndex: 2,
			resp: &raftv1.AppendEntriesResponse{
				Term:    1,
				Success: true,
			},
			wantState:     Leader,
			wantNextIndex: 3,
		},
		{
			name:         "success records match and commits with quorum",
			nextIndex:    2,
			reqPrevIndex: 1,
			reqEntries:   2,
			resp: &raftv1.AppendEntriesResponse{
				Term:    2,
				Success: true,
			},
			wantState:       Leader,
			wantNextIndex:   4,
			wantMatchIndex:  3,
			wantCommitIndex: 3,
		},
		{
			name:         "stale success does not move match backward",
			nextIndex:    4,
			matchIndex:   3,
			reqPrevIndex: 1,
			reqEntries:   1,
			resp: &raftv1.AppendEntriesResponse{
				Term:    2,
				Success: true,
			},
			wantState:       Leader,
			wantNextIndex:   4,
			wantMatchIndex:  3,
			wantCommitIndex: 3,
		},
		{
			name:         "failure backs off to previous index",
			nextIndex:    3,
			reqPrevIndex: 2,
			resp: &raftv1.AppendEntriesResponse{
				Term:    2,
				Success: false,
			},
			wantState:     Leader,
			wantNextIndex: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := newLeaderWithLog(t, 2, 1, 2)
			node.nextIndex["b"] = tt.nextIndex
			node.matchIndex["b"] = tt.matchIndex

			req := &raftv1.AppendEntriesRequest{
				Term:         2,
				PrevLogIndex: tt.reqPrevIndex,
				Entries:      make([]*raftv1.LogEntry, tt.reqEntries),
			}

			node.HandleAppendEntriesResponse("b", req, tt.resp)

			if node.state != tt.wantState {
				t.Fatalf("state = %v, want %v", node.state, tt.wantState)
			}
			if node.nextIndex["b"] != tt.wantNextIndex {
				t.Fatalf("next index = %d, want %d", node.nextIndex["b"], tt.wantNextIndex)
			}
			if node.matchIndex["b"] != tt.wantMatchIndex {
				t.Fatalf("match index = %d, want %d", node.matchIndex["b"], tt.wantMatchIndex)
			}
			if node.commitIndex != tt.wantCommitIndex {
				t.Fatalf("commit index = %d, want %d", node.commitIndex, tt.wantCommitIndex)
			}
		})
	}
}

func TestCommitRequiresEntryFromCurrentTerm(t *testing.T) {
	node := newLeaderWithLog(t, 3, 1, 2)
	node.matchIndex["b"] = 2
	node.matchIndex["c"] = 2

	node.advanceCommitIndex()

	if node.commitIndex != 0 {
		t.Fatalf("commit index = %d, want 0 before a current term entry is replicated", node.commitIndex)
	}

	node.matchIndex["b"] = 3
	node.advanceCommitIndex()

	if node.commitIndex != 3 {
		t.Fatalf("commit index = %d, want 3", node.commitIndex)
	}
}

func TestCommitNeedsQuorum(t *testing.T) {
	node := newLeaderWithLog(t, 1)

	node.advanceCommitIndex()

	if node.commitIndex != 0 {
		t.Fatalf("commit index = %d, want 0 with only the leader holding the entry", node.commitIndex)
	}

	node.matchIndex["c"] = 1
	node.advanceCommitIndex()

	if node.commitIndex != 1 {
		t.Fatalf("commit index = %d, want 1", node.commitIndex)
	}
}

func TestProposeRejectsNonLeader(t *testing.T) {
	node := NewNode("a", []NodeID{"b", "c"})

	index, err := node.Propose([]byte("set"))

	if !errors.Is(err, ErrNotLeader) {
		t.Fatalf("err = %v, want %v", err, ErrNotLeader)
	}
	if index != 0 {
		t.Fatalf("index = %d, want 0", index)
	}
}

func TestProposeAppendsCommandInCurrentTerm(t *testing.T) {
	node := newLeaderWithLog(t, 2, 1)

	index, err := node.Propose([]byte("set"))
	if err != nil {
		t.Fatalf("propose: %v", err)
	}

	entry, _ := node.log.Get(index)
	if index != 3 {
		t.Fatalf("index = %d, want 3", index)
	}
	if entry.term != 2 {
		t.Fatalf("term = %d, want 2", entry.term)
	}
	if string(entry.command) != "set" {
		t.Fatalf("command = %q, want %q", entry.command, "set")
	}
}

func TestSingleNodeCommitsImmediately(t *testing.T) {
	node := NewNode("a", nil)
	node.StartElection()

	index, err := node.Propose([]byte("set"))
	if err != nil {
		t.Fatalf("propose: %v", err)
	}

	if node.commitIndex != index {
		t.Fatalf("commit index = %d, want %d", node.commitIndex, index)
	}
}
