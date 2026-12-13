package config

import (
	"os"
	"strings"
	"time"
)

type Config struct {
	ID                string
	Addr              string
	Peers             map[string]string
	DataDir           string
	DebugAddr         string
	ElectionTimeout   time.Duration
	HeartbeatInterval time.Duration
	RPCTimeout        time.Duration
}

func Load() Config {
	return Config{
		ID:                os.Getenv("NODE_ID"),
		Addr:              getString("ADDR", ":8080"),
		Peers:             parsePeers(os.Getenv("PEERS")),
		DataDir:           getString("DATA_DIR", "data"),
		DebugAddr:         os.Getenv("DEBUG_ADDR"),
		ElectionTimeout:   getDuration("ELECTION_TIMEOUT", 300*time.Millisecond),
		HeartbeatInterval: getDuration("HEARTBEAT_INTERVAL", 50*time.Millisecond),
		RPCTimeout:        getDuration("RPC_TIMEOUT", 100*time.Millisecond),
	}
}

func getString(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}

	return fallback
}

func getDuration(key string, fallback time.Duration) time.Duration {
	value, err := time.ParseDuration(os.Getenv(key))
	if err != nil {
		return fallback
	}

	return value
}

func parsePeers(s string) map[string]string {
	peers := make(map[string]string)

	for peer := range strings.SplitSeq(s, ",") {
		id, addr, ok := strings.Cut(peer, "=")
		if ok {
			peers[id] = addr
		}
	}

	return peers
}
