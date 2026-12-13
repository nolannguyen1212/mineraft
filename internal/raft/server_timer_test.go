package raft

import (
	"context"
	"testing"
	"time"
)

func TestElectionTimerReportsTheCurrentWait(t *testing.T) {
	server := NewServer(NewNode("a", []NodeID{"b", "c"}), nil, &fakeStore{}, Config{
		ElectionTimeout:   50 * time.Millisecond,
		HeartbeatInterval: time.Hour,
	})

	if elapsed, total := server.ElectionTimer(); elapsed != 0 || total != 0 {
		t.Fatalf("timer before start = %v of %v, want 0 of 0", elapsed, total)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	server.Start(ctx)

	deadline := time.Now().Add(5 * time.Second)

	for time.Now().Before(deadline) {
		if _, total := server.ElectionTimer(); total > 0 {
			break
		}

		time.Sleep(time.Millisecond)
	}

	_, total := server.ElectionTimer()
	if total < 50*time.Millisecond || total >= 100*time.Millisecond {
		t.Fatalf("total = %v, want from 50ms up to 100ms", total)
	}
}

func TestServerAddsPeersAndListsThem(t *testing.T) {
	server := NewServer(NewNode("a", []NodeID{"b"}), nil, &fakeStore{}, Config{})

	server.AddPeer("c")
	server.AddPeer("c")
	server.AddPeer("a")

	peers := server.Peers()

	if len(peers) != 2 || peers[0] != "b" || peers[1] != "c" {
		t.Fatalf("peers = %v, want [b c]", peers)
	}
}
