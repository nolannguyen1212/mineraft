package raft

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	raftv1 "github.com/nolannguyen1212/mineraft/proto/raft/v1"
)

const (
	clusterWait = 5 * time.Second
	clusterTick = 5 * time.Millisecond
)

type memNetwork struct {
	mu      sync.Mutex
	servers map[NodeID]*Server
	down    map[NodeID]bool
}

func (m *memNetwork) setDown(id NodeID, down bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.down[id] = down
}

func (m *memNetwork) isDown(id NodeID) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.down[id]
}

func (m *memNetwork) reach(from, to NodeID) (*Server, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.down[from] || m.down[to] {
		return nil, ErrUnreachable
	}

	return m.servers[to], nil
}

type memTransport struct {
	from    NodeID
	network *memNetwork
}

func (t *memTransport) RequestVote(
	_ context.Context,
	nodeID NodeID,
	req *raftv1.RequestVoteRequest,
) (*raftv1.RequestVoteResponse, error) {
	server, err := t.network.reach(t.from, nodeID)
	if err != nil {
		return nil, err
	}

	return server.HandleVoteRequest(req), nil
}

func (t *memTransport) AppendEntries(
	_ context.Context,
	nodeID NodeID,
	req *raftv1.AppendEntriesRequest,
) (*raftv1.AppendEntriesResponse, error) {
	server, err := t.network.reach(t.from, nodeID)
	if err != nil {
		return nil, err
	}

	return server.HandleAppendEntries(req), nil
}

type cluster struct {
	network *memNetwork
	ids     []NodeID
}

func newCluster(t *testing.T, size int) *cluster {
	t.Helper()

	c := &cluster{
		network: &memNetwork{
			servers: make(map[NodeID]*Server, size),
			down:    make(map[NodeID]bool, size),
		},
	}

	for i := range size {
		c.ids = append(c.ids, fmt.Sprintf("n%d", i+1))
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	for _, id := range c.ids {
		peers := make([]NodeID, 0, size-1)

		for _, peer := range c.ids {
			if peer != id {
				peers = append(peers, peer)
			}
		}

		c.network.servers[id] = NewServer(
			NewNode(id, peers),
			&memTransport{
				from:    id,
				network: c.network,
			},
			Config{
				ElectionTimeout:   50 * time.Millisecond,
				HeartbeatInterval: 10 * time.Millisecond,
			},
		)
	}

	for _, server := range c.network.servers {
		server.Start(ctx)
	}

	return c
}

func (c *cluster) leader() *Server {
	for _, id := range c.ids {
		if c.network.isDown(id) {
			continue
		}

		server := c.network.servers[id]
		if server.Status().State == Leader {
			return server
		}
	}

	return nil
}

func (c *cluster) waitFor(t *testing.T, description string, condition func() bool) {
	t.Helper()

	deadline := time.Now().Add(clusterWait)

	for time.Now().Before(deadline) {
		if condition() {
			return
		}

		time.Sleep(clusterTick)
	}

	t.Fatalf("timed out waiting for %s", description)
}

func (c *cluster) waitForLeader(t *testing.T) *Server {
	t.Helper()

	c.waitFor(t, "a leader", func() bool {
		return c.leader() != nil
	})

	return c.leader()
}

func (c *cluster) waitForCommit(t *testing.T, index int64) {
	t.Helper()

	c.waitFor(t, fmt.Sprintf("commit index %d on every live node", index), func() bool {
		for _, id := range c.ids {
			if c.network.isDown(id) {
				continue
			}

			if c.network.servers[id].Status().CommitIndex < index {
				return false
			}
		}

		return true
	})
}

func (c *cluster) propose(t *testing.T, command string) int64 {
	t.Helper()

	var index int64

	c.waitFor(t, "a leader to accept the proposal", func() bool {
		leader := c.leader()
		if leader == nil {
			return false
		}

		var err error
		index, err = leader.Propose([]byte(command))

		return err == nil
	})

	return index
}

func TestClusterReplicatesProposalsToEveryNode(t *testing.T) {
	c := newCluster(t, 3)
	c.waitForLeader(t)

	first := c.propose(t, "first")
	second := c.propose(t, "second")

	c.waitForCommit(t, second)

	if second != first+1 {
		t.Fatalf("second index = %d, want %d", second, first+1)
	}

	for _, id := range c.ids {
		status := c.network.servers[id].Status()

		if status.LastIndex != second {
			t.Fatalf("%s last index = %d, want %d", id, status.LastIndex, second)
		}
	}
}

func TestClusterKeepsCommittedEntriesAcrossLeaderFailure(t *testing.T) {
	c := newCluster(t, 3)

	oldLeader := c.waitForLeader(t)
	oldLeaderID := oldLeader.Status().ID

	committed := c.propose(t, "before failure")
	c.waitForCommit(t, committed)

	c.network.setDown(oldLeaderID, true)

	c.waitFor(t, "a new leader", func() bool {
		leader := c.leader()

		return leader != nil && leader.Status().ID != oldLeaderID
	})

	afterFailure := c.propose(t, "after failure")
	c.waitForCommit(t, afterFailure)

	c.network.setDown(oldLeaderID, false)
	c.waitForCommit(t, afterFailure)

	status := oldLeader.Status()
	if status.State != Follower {
		t.Fatalf("old leader state = %v, want %v", status.State, Follower)
	}
	if status.LastIndex < afterFailure {
		t.Fatalf("old leader last index = %d, want at least %d", status.LastIndex, afterFailure)
	}
}
