package transport

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/nolannguyen1212/mineraft/internal/observe"
	"github.com/nolannguyen1212/mineraft/internal/raft"
	raftv1 "github.com/nolannguyen1212/mineraft/proto/raft/v1"
)

type memoryStore struct{}

func (memoryStore) Load() (raft.PersistentState, error) {
	return raft.PersistentState{}, nil
}

func (memoryStore) Save(raft.PersistentState) error {
	return nil
}

func startPeer(t *testing.T) string {
	t.Helper()

	peer := raft.NewServer(raft.NewNode("peer", []raft.NodeID{"me"}), nil, memoryStore{}, raft.Config{})

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	grpcServer := NewGRPCServer(peer)

	go func() {
		_ = grpcServer.Serve(listener)
	}()

	t.Cleanup(grpcServer.Stop)

	return listener.Addr().String()
}

func newRecordingClient(t *testing.T, addr string) (*Client, *observe.Recorder) {
	t.Helper()

	recorder := &observe.Recorder{}

	client, err := NewClient("me", map[raft.NodeID]string{"peer": addr}, 2*time.Second, recorder)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	t.Cleanup(func() {
		_ = client.Close()
	})

	return client, recorder
}

func TestHeartbeatAndItsReplyAreRecorded(t *testing.T) {
	client, recorder := newRecordingClient(t, startPeer(t))

	_, err := client.Heartbeat(context.Background(), "peer", &raftv1.HeartbeatRequest{
		Term:     3,
		LeaderId: "me",
	})
	if err != nil {
		t.Fatalf("heartbeat: %v", err)
	}

	messages, _ := recorder.Since(0)

	want := []observe.Message{
		{Kind: observe.KindHeartbeat, From: "me", To: "peer", Term: 3},
		{Kind: observe.KindHeartbeatReply, From: "peer", To: "me", Term: 3},
	}
	if len(messages) != len(want) {
		t.Fatalf("messages = %+v, want %d", messages, len(want))
	}

	for i := range want {
		got := messages[i]
		if got.Kind != want[i].Kind || got.From != want[i].From || got.To != want[i].To || got.Term != want[i].Term {
			t.Fatalf("message %d = %+v, want %+v", i, got, want[i])
		}
	}
}

func TestVoteAndItsAnswerAreRecorded(t *testing.T) {
	client, recorder := newRecordingClient(t, startPeer(t))

	resp, err := client.RequestVote(context.Background(), "peer", &raftv1.RequestVoteRequest{
		Term:        1,
		CandidateId: "me",
	})
	if err != nil {
		t.Fatalf("request vote: %v", err)
	}

	messages, _ := recorder.Since(0)

	if len(messages) != 2 {
		t.Fatalf("messages = %+v, want 2", messages)
	}
	if messages[0].Kind != observe.KindVote || messages[0].From != "me" || messages[0].To != "peer" {
		t.Fatalf("first message = %+v, want a vote request from me to peer", messages[0])
	}

	wantKind := observe.KindVoteDenied
	if resp.GetVoteGranted() {
		wantKind = observe.KindVoteGranted
	}
	if messages[1].Kind != wantKind || messages[1].From != "peer" || messages[1].To != "me" {
		t.Fatalf("second message = %+v, want %s from peer to me", messages[1], wantKind)
	}
}

func TestAnUnreachablePeerRecordsOnlyTheRequest(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	recorder := &observe.Recorder{}

	client, err := NewClient("me", map[raft.NodeID]string{"peer": addr}, 300*time.Millisecond, recorder)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	if _, err := client.Heartbeat(context.Background(), "peer", &raftv1.HeartbeatRequest{Term: 1}); err == nil {
		t.Fatal("heartbeat to a closed port succeeded, want an error")
	}

	messages, _ := recorder.Since(0)
	if len(messages) != 1 || messages[0].Kind != observe.KindHeartbeat {
		t.Fatalf("messages = %+v, want only the heartbeat request", messages)
	}
}

func TestAPeerAddedLaterCanBeReached(t *testing.T) {
	recorder := &observe.Recorder{}

	client, err := NewClient("me", nil, 2*time.Second, recorder)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})

	_, err = client.Heartbeat(context.Background(), "peer", &raftv1.HeartbeatRequest{Term: 1})
	if !errors.Is(err, raft.ErrUnreachable) {
		t.Fatalf("heartbeat to an unknown peer: err = %v, want %v", err, raft.ErrUnreachable)
	}

	addr := startPeer(t)

	if err := client.AddPeer("peer", addr); err != nil {
		t.Fatalf("add peer: %v", err)
	}
	if err := client.AddPeer("peer", "somewhere-else:1"); err != nil {
		t.Fatalf("add the same peer again: %v", err)
	}

	if _, err := client.Heartbeat(context.Background(), "peer", &raftv1.HeartbeatRequest{Term: 1, LeaderId: "me"}); err != nil {
		t.Fatalf("heartbeat after adding the peer: %v", err)
	}
}
