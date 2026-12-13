package config

import (
	"maps"
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	cfg := Load()

	if cfg.ID != "" {
		t.Fatalf("id = %q, want empty", cfg.ID)
	}
	if cfg.Addr != ":8080" {
		t.Fatalf("addr = %q, want %q", cfg.Addr, ":8080")
	}
	if len(cfg.Peers) != 0 {
		t.Fatalf("peers = %v, want empty", cfg.Peers)
	}
	if cfg.DebugAddr != "" {
		t.Fatalf("debug addr = %q, want empty", cfg.DebugAddr)
	}
	if cfg.DataDir != "data" {
		t.Fatalf("data dir = %q, want %q", cfg.DataDir, "data")
	}
	if cfg.ElectionTimeout != 300*time.Millisecond {
		t.Fatalf("election timeout = %v, want 300ms", cfg.ElectionTimeout)
	}
	if cfg.HeartbeatInterval != 50*time.Millisecond {
		t.Fatalf("heartbeat interval = %v, want 50ms", cfg.HeartbeatInterval)
	}
	if cfg.RPCTimeout != 100*time.Millisecond {
		t.Fatalf("rpc timeout = %v, want 100ms", cfg.RPCTimeout)
	}
}

func TestLoadFromEnv(t *testing.T) {
	t.Setenv("NODE_ID", "raft1")
	t.Setenv("ADDR", ":9090")
	t.Setenv("PEERS", "raft2=raft2:8080,raft3=raft3:8080")
	t.Setenv("DATA_DIR", "/var/mineraft")
	t.Setenv("DEBUG_ADDR", ":9090")
	t.Setenv("ELECTION_TIMEOUT", "1s")
	t.Setenv("HEARTBEAT_INTERVAL", "20ms")
	t.Setenv("RPC_TIMEOUT", "50ms")

	cfg := Load()

	wantPeers := map[string]string{
		"raft2": "raft2:8080",
		"raft3": "raft3:8080",
	}
	if cfg.ID != "raft1" {
		t.Fatalf("id = %q, want %q", cfg.ID, "raft1")
	}
	if cfg.Addr != ":9090" {
		t.Fatalf("addr = %q, want %q", cfg.Addr, ":9090")
	}
	if !maps.Equal(cfg.Peers, wantPeers) {
		t.Fatalf("peers = %v, want %v", cfg.Peers, wantPeers)
	}
	if cfg.DebugAddr != ":9090" {
		t.Fatalf("debug addr = %q, want %q", cfg.DebugAddr, ":9090")
	}
	if cfg.DataDir != "/var/mineraft" {
		t.Fatalf("data dir = %q, want %q", cfg.DataDir, "/var/mineraft")
	}
	if cfg.ElectionTimeout != time.Second {
		t.Fatalf("election timeout = %v, want 1s", cfg.ElectionTimeout)
	}
	if cfg.HeartbeatInterval != 20*time.Millisecond {
		t.Fatalf("heartbeat interval = %v, want 20ms", cfg.HeartbeatInterval)
	}
	if cfg.RPCTimeout != 50*time.Millisecond {
		t.Fatalf("rpc timeout = %v, want 50ms", cfg.RPCTimeout)
	}
}

func TestLoadInvalidDurationFallsBack(t *testing.T) {
	t.Setenv("ELECTION_TIMEOUT", "abc")

	if got := Load().ElectionTimeout; got != 300*time.Millisecond {
		t.Fatalf("election timeout = %v, want 300ms", got)
	}
}
