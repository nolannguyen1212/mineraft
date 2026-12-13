package docker

import (
	"context"
	"errors"
	"testing"
)

type recordingAdder struct {
	calls []string
	peers []Peer
	err   error
}

func (r *recordingAdder) Add(_ context.Context, service string, peers []Peer) error {
	r.calls = append(r.calls, "add "+service)
	r.peers = append(r.peers, peers...)

	return r.err
}

func TestSpawnStartsNodesWithIncreasingIdsThatKnowEachOther(t *testing.T) {
	adder := &recordingAdder{}

	peers, err := Spawn(context.Background(), adder, "raft", 3)
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}

	if len(adder.calls) != 3 || adder.calls[0] != "add raft1" || adder.calls[1] != "add raft2" || adder.calls[2] != "add raft3" {
		t.Fatalf("calls = %v, want raft1, raft2 and raft3 added in order", adder.calls)
	}

	want := []Peer{
		{ID: "raft1", Addr: "raft1:8080"},
		{ID: "raft2", Addr: "raft2:8080"},
		{ID: "raft3", Addr: "raft3:8080"},
	}

	if len(peers) != len(want) {
		t.Fatalf("peers = %+v, want %+v", peers, want)
	}

	for i := range want {
		if peers[i] != want[i] {
			t.Fatalf("peer %d = %+v, want %+v", i, peers[i], want[i])
		}
	}

	if len(adder.peers) != 9 {
		t.Fatalf("peers given to the nodes = %d, want every node to be given all three", len(adder.peers))
	}
}

func TestSpawnStopsAtTheFirstFailure(t *testing.T) {
	adder := &recordingAdder{err: errors.New("docker is down")}

	if _, err := Spawn(context.Background(), adder, "raft", 3); err == nil {
		t.Fatal("spawn succeeded, want the adder error")
	}

	if len(adder.calls) != 1 {
		t.Fatalf("calls = %v, want it to stop after the first failure", adder.calls)
	}
}
