package cluster

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nolannguyen1212/mineraft/internal/raft"
)

var ErrUnknownNode = errors.New("unknown node")

const stoppedState = "stopped"

type NodeInfo struct {
	ID        string `json:"id"`
	State     string `json:"state"`
	Term      int64  `json:"term"`
	Running   bool   `json:"running"`
	ElapsedMs int64  `json:"elapsedMs"`
	TimeoutMs int64  `json:"timeoutMs"`
}

type member struct {
	server  *raft.Server
	store   *memStore
	cancel  context.CancelFunc
	running bool
}

type Cluster struct {
	mu      sync.Mutex
	ctx     context.Context
	cfg     raft.Config
	latency time.Duration
	members map[raft.NodeID]*member
	order   []raft.NodeID
	nextID  int
	events  events
}

func New(ctx context.Context, size int, cfg raft.Config, latency time.Duration) *Cluster {
	c := &Cluster{
		ctx:     ctx,
		cfg:     cfg,
		latency: latency,
		members: make(map[raft.NodeID]*member, size),
	}

	for range size {
		c.register()
	}

	for _, id := range c.order {
		c.start(id)
	}

	return c
}

func (c *Cluster) Nodes() []NodeInfo {
	c.mu.Lock()
	defer c.mu.Unlock()

	nodes := make([]NodeInfo, 0, len(c.order))

	for _, id := range c.order {
		nodes = append(nodes, c.info(id))
	}

	return nodes
}

func (c *Cluster) Latency() time.Duration {
	return c.latency
}

func (c *Cluster) Messages(after uint64) ([]Message, uint64) {
	return c.events.since(after)
}

func (c *Cluster) Add() NodeInfo {
	c.mu.Lock()
	defer c.mu.Unlock()

	id := c.nextNodeID()

	for _, existing := range c.order {
		c.members[existing].server.AddPeer(id)
	}

	c.registerAs(id)
	c.start(id)

	return c.info(id)
}

func (c *Cluster) Stop(id raft.NodeID) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	m, ok := c.members[id]
	if !ok {
		return ErrUnknownNode
	}

	if m.running {
		m.cancel()
		m.running = false
	}

	return nil
}

func (c *Cluster) Start(id raft.NodeID) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	m, ok := c.members[id]
	if !ok {
		return ErrUnknownNode
	}

	if !m.running {
		c.start(id)
	}

	return nil
}

func (c *Cluster) register() {
	c.registerAs(c.nextNodeID())
}

func (c *Cluster) registerAs(id raft.NodeID) {
	c.order = append(c.order, id)
	c.members[id] = &member{store: &memStore{}}
}

func (c *Cluster) nextNodeID() raft.NodeID {
	c.nextID++

	return fmt.Sprintf("n%d", c.nextID)
}

func (c *Cluster) start(id raft.NodeID) {
	m := c.members[id]

	node := raft.NewNode(id, c.peersOf(id))
	node.Restore(m.store.snapshot())

	ctx, cancel := context.WithCancel(c.ctx)

	m.server = raft.NewServer(
		node,
		&transport{
			ctx:     ctx,
			from:    id,
			cluster: c,
		},
		m.store,
		c.cfg,
	)
	m.cancel = cancel
	m.running = true

	m.server.Start(ctx)
}

func (c *Cluster) peersOf(id raft.NodeID) []raft.NodeID {
	peers := make([]raft.NodeID, 0, len(c.order)-1)

	for _, other := range c.order {
		if other != id {
			peers = append(peers, other)
		}
	}

	return peers
}

func (c *Cluster) info(id raft.NodeID) NodeInfo {
	m := c.members[id]
	if !m.running {
		return NodeInfo{
			ID:      id,
			State:   stoppedState,
			Term:    m.store.snapshot().Term,
			Running: false,
		}
	}

	status := m.server.Status()
	elapsed, timeout := m.server.ElectionTimer()

	return NodeInfo{
		ID:        id,
		State:     status.State.String(),
		Term:      status.Term,
		Running:   true,
		ElapsedMs: elapsed.Milliseconds(),
		TimeoutMs: timeout.Milliseconds(),
	}
}

func (c *Cluster) route(ctx context.Context, from, to raft.NodeID) (*raft.Server, error) {
	if ctx.Err() != nil {
		return nil, raft.ErrUnreachable
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	source, sourceOK := c.members[from]
	target, targetOK := c.members[to]

	if !sourceOK || !targetOK || !source.running || !target.running {
		return nil, raft.ErrUnreachable
	}

	return target.server, nil
}
