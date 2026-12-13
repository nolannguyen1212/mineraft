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

	return server.HandleVoteRequest(req)
}

func (t *memTransport) Heartbeat(
	_ context.Context,
	nodeID NodeID,
	req *raftv1.HeartbeatRequest,
) (*raftv1.HeartbeatResponse, error) {
	server, err := t.network.reach(t.from, nodeID)
	if err != nil {
		return nil, err
	}

	return server.HandleHeartbeat(req)
}

type cluster struct {
	network *memNetwork
	ids     []NodeID
	leaders map[int64]NodeID
}

func newCluster(t *testing.T, size int) *cluster {
	t.Helper()

	c := &cluster{
		network: &memNetwork{
			servers: make(map[NodeID]*Server, size),
			down:    make(map[NodeID]bool, size),
		},
		leaders: make(map[int64]NodeID),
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
			&fakeStore{},
			Config{
				ElectionTimeout:   100 * time.Millisecond,
				HeartbeatInterval: 10 * time.Millisecond,
			},
		)
	}

	for _, server := range c.network.servers {
		server.Start(ctx)
	}

	return c
}

func (c *cluster) status(id NodeID) Status {
	return c.network.servers[id].Status()
}

func (c *cluster) observe(t *testing.T) {
	t.Helper()

	for _, id := range c.ids {
		status := c.status(id)
		if status.State != Leader {
			continue
		}

		if previous, ok := c.leaders[status.Term]; ok && previous != id {
			t.Fatalf("two leaders in term %d: %s and %s", status.Term, previous, id)
		}

		c.leaders[status.Term] = id
	}
}

func (c *cluster) liveLeader() (Status, bool) {
	for _, id := range c.ids {
		if c.network.isDown(id) {
			continue
		}

		if status := c.status(id); status.State == Leader {
			return status, true
		}
	}

	return Status{}, false
}

func (c *cluster) waitFor(t *testing.T, description string, condition func() bool) {
	t.Helper()

	deadline := time.Now().Add(clusterWait)

	for time.Now().Before(deadline) {
		c.observe(t)

		if condition() {
			return
		}

		time.Sleep(clusterTick)
	}

	t.Fatalf("timed out waiting for %s", description)
}

func (c *cluster) waitForLeader(t *testing.T, notID NodeID) Status {
	t.Helper()

	var leader Status

	c.waitFor(t, "a leader", func() bool {
		status, ok := c.liveLeader()
		leader = status

		return ok && status.ID != notID
	})

	return leader
}

func (c *cluster) waitForAgreement(t *testing.T, leader Status) {
	t.Helper()

	c.waitFor(t, "every live node to follow the leader's term", func() bool {
		for _, id := range c.ids {
			if c.network.isDown(id) || id == leader.ID {
				continue
			}

			status := c.status(id)
			if status.State != Follower || status.Term != leader.Term {
				return false
			}
		}

		return true
	})
}

func (c *cluster) waitForSingleLeader(t *testing.T) Status {
	t.Helper()

	var leader Status

	c.waitFor(t, "exactly one leader that every live node follows", func() bool {
		var leaders []Status
		var others []Status

		for _, id := range c.ids {
			if c.network.isDown(id) {
				continue
			}

			status := c.status(id)
			if status.State == Leader {
				leaders = append(leaders, status)
				continue
			}

			others = append(others, status)
		}

		if len(leaders) != 1 {
			return false
		}

		for _, other := range others {
			if other.State != Follower || other.Term != leaders[0].Term {
				return false
			}
		}

		leader = leaders[0]

		return true
	})

	return leader
}

func (c *cluster) settle(t *testing.T, duration time.Duration) {
	t.Helper()

	deadline := time.Now().Add(duration)

	for time.Now().Before(deadline) {
		c.observe(t)
		time.Sleep(clusterTick)
	}
}

func TestClusterElectsOneLeader(t *testing.T) {
	c := newCluster(t, 3)

	leader := c.waitForLeader(t, NilNodeID)
	c.waitForAgreement(t, leader)
	c.settle(t, 300*time.Millisecond)

	got, ok := c.liveLeader()
	if !ok {
		t.Fatal("no leader after the cluster settled")
	}
	if got.ID != leader.ID || got.Term != leader.Term {
		t.Fatalf("leader changed from %s in term %d to %s in term %d", leader.ID, leader.Term, got.ID, got.Term)
	}
}

func TestClusterElectsNewLeaderAfterLeaderFailure(t *testing.T) {
	c := newCluster(t, 3)

	oldLeader := c.waitForLeader(t, NilNodeID)
	c.waitForAgreement(t, oldLeader)

	c.network.setDown(oldLeader.ID, true)

	newLeader := c.waitForLeader(t, oldLeader.ID)
	if newLeader.Term <= oldLeader.Term {
		t.Fatalf("new leader term = %d, want above %d", newLeader.Term, oldLeader.Term)
	}

	c.network.setDown(oldLeader.ID, false)

	current := c.waitForSingleLeader(t)
	if current.Term < newLeader.Term {
		t.Fatalf("leader term = %d after the old leader came back, want at least %d", current.Term, newLeader.Term)
	}

	c.settle(t, 300*time.Millisecond)
}

func TestClusterWithoutMajorityElectsNoLeader(t *testing.T) {
	c := newCluster(t, 3)

	leader := c.waitForLeader(t, NilNodeID)
	c.waitForAgreement(t, leader)

	var survivor NodeID

	for _, id := range c.ids {
		if id == leader.ID || survivor != NilNodeID {
			c.network.setDown(id, true)
			continue
		}

		survivor = id
	}

	deadline := time.Now().Add(500 * time.Millisecond)

	for time.Now().Before(deadline) {
		c.observe(t)

		if got := c.status(survivor); got.State == Leader {
			t.Fatalf("%s became leader in term %d without a majority", survivor, got.Term)
		}

		time.Sleep(clusterTick)
	}

	if got := c.status(survivor); got.Term <= leader.Term {
		t.Fatalf("survivor term = %d, want above %d after it tried to get elected", got.Term, leader.Term)
	}
}
