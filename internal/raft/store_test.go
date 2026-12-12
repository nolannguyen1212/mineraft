package raft

import (
	"context"
	"errors"
	"sync"
	"testing"

	raftv1 "github.com/nolannguyen1212/mineraft/proto/raft/v1"
)

var errDiskFull = errors.New("disk full")

type fakeStore struct {
	saves []PersistentState
	err   error
}

func (f *fakeStore) Load() (PersistentState, error) {
	return PersistentState{}, nil
}

func (f *fakeStore) Save(state PersistentState) error {
	if f.err != nil {
		return f.err
	}

	f.saves = append(f.saves, state)

	return nil
}

func (f *fakeStore) last() PersistentState {
	if len(f.saves) == 0 {
		return PersistentState{}
	}

	return f.saves[len(f.saves)-1]
}

type recordingTransport struct {
	mu         sync.Mutex
	store      *fakeStore
	atVoteCall []PersistentState
}

func (r *recordingTransport) RequestVote(
	_ context.Context,
	_ NodeID,
	_ *raftv1.RequestVoteRequest,
) (*raftv1.RequestVoteResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.atVoteCall = append(r.atVoteCall, r.store.last())

	return nil, ErrUnreachable
}

func (r *recordingTransport) Heartbeat(
	context.Context,
	NodeID,
	*raftv1.HeartbeatRequest,
) (*raftv1.HeartbeatResponse, error) {
	return nil, ErrUnreachable
}

func newTestServer(store *fakeStore) *Server {
	return NewServer(
		NewNode("a", []NodeID{"b", "c"}),
		&recordingTransport{store: store},
		store,
		Config{},
	)
}

func TestRestoredNodeKeepsItsVote(t *testing.T) {
	node := NewNode("a", []NodeID{"b", "c"})
	node.Restore(PersistentState{
		Term:     3,
		VotedFor: "b",
	})

	other := node.HandleVoteRequest(&raftv1.RequestVoteRequest{
		Term:        3,
		CandidateId: "c",
	})
	same := node.HandleVoteRequest(&raftv1.RequestVoteRequest{
		Term:        3,
		CandidateId: "b",
	})

	if other.GetVoteGranted() {
		t.Fatal("granted a second vote in the same term")
	}
	if !same.GetVoteGranted() {
		t.Fatal("refused the candidate it had already voted for")
	}
}

func TestVoteIsSavedBeforeReplying(t *testing.T) {
	store := &fakeStore{}
	server := newTestServer(store)

	resp, err := server.HandleVoteRequest(&raftv1.RequestVoteRequest{
		Term:        1,
		CandidateId: "b",
	})
	if err != nil {
		t.Fatalf("handle vote request: %v", err)
	}

	want := PersistentState{
		Term:     1,
		VotedFor: "b",
	}
	if !resp.GetVoteGranted() {
		t.Fatal("vote not granted")
	}
	if got := store.last(); got != want {
		t.Fatalf("saved state = %+v, want %+v", got, want)
	}
}

func TestVoteFailsWhenStateCannotBeSaved(t *testing.T) {
	store := &fakeStore{err: errDiskFull}
	server := newTestServer(store)

	resp, err := server.HandleVoteRequest(&raftv1.RequestVoteRequest{
		Term:        1,
		CandidateId: "b",
	})

	if !errors.Is(err, errDiskFull) {
		t.Fatalf("err = %v, want %v", err, errDiskFull)
	}
	if resp != nil {
		t.Fatalf("response = %+v, want nil", resp)
	}
}

func TestHeartbeatsOnlySaveWhenStateChanges(t *testing.T) {
	store := &fakeStore{}
	server := newTestServer(store)
	req := &raftv1.HeartbeatRequest{
		Term:     2,
		LeaderId: "b",
	}

	for range 3 {
		if _, err := server.HandleHeartbeat(req); err != nil {
			t.Fatalf("handle heartbeat: %v", err)
		}
	}

	if len(store.saves) != 1 {
		t.Fatalf("saves = %d, want 1", len(store.saves))
	}
	if got := store.last().Term; got != 2 {
		t.Fatalf("saved term = %d, want 2", got)
	}
}

func TestElectionSavesStateBeforeAskingForVotes(t *testing.T) {
	store := &fakeStore{}
	transport := &recordingTransport{store: store}
	server := NewServer(NewNode("a", []NodeID{"b", "c"}), transport, store, Config{})

	server.startElection(context.Background())

	want := PersistentState{
		Term:     1,
		VotedFor: "a",
	}
	if len(transport.atVoteCall) != 2 {
		t.Fatalf("vote requests = %d, want 2", len(transport.atVoteCall))
	}
	for _, got := range transport.atVoteCall {
		if got != want {
			t.Fatalf("state saved when asking for votes = %+v, want %+v", got, want)
		}
	}
}

func TestElectionDoesNotAskForVotesWhenStateCannotBeSaved(t *testing.T) {
	store := &fakeStore{err: errDiskFull}
	transport := &recordingTransport{store: store}
	server := NewServer(NewNode("a", []NodeID{"b", "c"}), transport, store, Config{})

	server.startElection(context.Background())

	if len(transport.atVoteCall) != 0 {
		t.Fatalf("vote requests = %d, want 0", len(transport.atVoteCall))
	}
}
