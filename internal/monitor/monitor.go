package monitor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nolannguyen1212/mineraft/internal/observe"
)

var (
	ErrUnknownNode     = errors.New("unknown node")
	ErrControlDisabled = errors.New("stopping, starting and adding nodes is not enabled")
)

const (
	stoppedState = "stopped"
	fetchTimeout = 400 * time.Millisecond
	maxEvents    = 200

	PeerPort  = "8080"
	DebugPort = "9090"
)

type Target struct {
	ID  string
	URL string
}

type Peer struct {
	ID   string
	Addr string
}

type NodeInfo struct {
	ID           string `json:"id"`
	State        string `json:"state"`
	Term         int64  `json:"term"`
	Running      bool   `json:"running"`
	ElapsedMs    int64  `json:"elapsedMs"`
	TimeoutMs    int64  `json:"timeoutMs"`
	Controllable bool   `json:"controllable"`
}

type Event struct {
	Seq  uint64 `json:"seq"`
	At   int64  `json:"at"`
	Node string `json:"node"`
	Kind string `json:"kind"`
	Text string `json:"text"`
}

type Controller interface {
	Stop(ctx context.Context, service string) error
	Start(ctx context.Context, service string) error
	Add(ctx context.Context, service string, peers []Peer) error
}

type tracked struct {
	info      NodeInfo
	fetchedAt time.Time
	boot      int64
	cursor    uint64
	synced    bool
	seen      bool
}

type Monitor struct {
	PeerPort string

	client     *http.Client
	controller Controller
	recorder   *observe.Recorder
	events     *eventBuffer
	now        func() time.Time

	mu       sync.Mutex
	targets  []Target
	nodes    map[string]*tracked
	runCtx   context.Context
	interval time.Duration
	watchers sync.WaitGroup
}

func New(targets []Target, controller Controller) *Monitor {
	m := &Monitor{
		PeerPort:   PeerPort,
		client:     &http.Client{Timeout: fetchTimeout},
		controller: controller,
		recorder:   &observe.Recorder{},
		events:     &eventBuffer{},
		now:        time.Now,
		nodes:      make(map[string]*tracked, len(targets)),
	}

	for _, target := range targets {
		m.register(target)
	}

	return m
}

func (m *Monitor) Run(ctx context.Context, interval time.Duration) {
	m.mu.Lock()

	m.runCtx = ctx
	m.interval = interval

	for _, target := range m.targets {
		m.startWatching(target)
	}

	m.mu.Unlock()

	m.watchers.Wait()
}

func (m *Monitor) Nodes() []NodeInfo {
	m.mu.Lock()
	defer m.mu.Unlock()

	nodes := make([]NodeInfo, 0, len(m.targets))
	now := m.now()

	for _, target := range m.targets {
		nodes = append(nodes, m.nodes[target.ID].current(now))
	}

	return nodes
}

func (t *tracked) current(now time.Time) NodeInfo {
	info := t.info

	if !info.Running || info.TimeoutMs <= 0 {
		return info
	}

	age := now.Sub(t.fetchedAt).Milliseconds()
	info.ElapsedMs = min(info.ElapsedMs+age, info.TimeoutMs)

	return info
}

func (m *Monitor) Messages(after uint64) ([]observe.Message, uint64) {
	return m.recorder.Since(after)
}

func (m *Monitor) Events(after uint64) ([]Event, uint64) {
	return m.events.since(after)
}

func (m *Monitor) Stop(ctx context.Context, id string) error {
	if err := m.check(id); err != nil {
		return err
	}

	return m.controller.Stop(ctx, id)
}

func (m *Monitor) Start(ctx context.Context, id string) error {
	if err := m.check(id); err != nil {
		return err
	}

	return m.controller.Start(ctx, id)
}

func (m *Monitor) AddNode(ctx context.Context) (NodeInfo, error) {
	if m.controller == nil {
		return NodeInfo{}, ErrControlDisabled
	}

	m.mu.Lock()
	id := m.nextID()
	template := m.targets[0]
	peers := make([]Peer, 0, len(m.targets))

	for _, target := range m.targets {
		peers = append(peers, Peer{ID: target.ID, Addr: m.peerAddr(target)})
	}
	m.mu.Unlock()

	if err := m.controller.Add(ctx, id, peers); err != nil {
		return NodeInfo{}, err
	}

	debugURL, err := withHost(template.URL, id)
	if err != nil {
		return NodeInfo{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	m.register(Target{ID: id, URL: debugURL})
	m.events.add(id, "added", "joins the cluster")

	if m.runCtx != nil {
		m.startWatching(Target{ID: id, URL: debugURL})
	}

	return m.nodes[id].info, nil
}

func (m *Monitor) check(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.nodes[id]; !ok {
		return ErrUnknownNode
	}

	if m.controller == nil {
		return ErrControlDisabled
	}

	return nil
}

func (m *Monitor) register(target Target) {
	m.targets = append(m.targets, target)
	m.nodes[target.ID] = &tracked{
		info: NodeInfo{
			ID:           target.ID,
			State:        stoppedState,
			Controllable: m.controller != nil,
		},
	}
}

func (m *Monitor) startWatching(target Target) {
	m.watchers.Go(func() {
		m.watch(m.runCtx, target, m.interval)
	})
}

func (m *Monitor) nextID() string {
	prefix := strings.TrimRight(m.targets[0].ID, "0123456789")
	highest := 0

	for _, target := range m.targets {
		rest, ok := strings.CutPrefix(target.ID, prefix)
		if !ok {
			continue
		}

		if number, err := strconv.Atoi(rest); err == nil && number > highest {
			highest = number
		}
	}

	return prefix + strconv.Itoa(highest+1)
}

func (m *Monitor) peerAddr(target Target) string {
	parsed, err := url.Parse(target.URL)
	if err != nil {
		return target.ID + ":" + m.PeerPort
	}

	return net.JoinHostPort(parsed.Hostname(), m.PeerPort)
}

func (m *Monitor) watch(ctx context.Context, target Target, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		m.pollNode(ctx, target)

		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

func (m *Monitor) pollNode(ctx context.Context, target Target) {
	report, err := m.fetch(ctx, target)

	m.mu.Lock()
	missing := m.apply(target, report, err)
	m.mu.Unlock()

	for _, peer := range missing {
		m.addPeer(ctx, target, peer)
	}
}

func (m *Monitor) apply(target Target, report observe.Report, err error) []Peer {
	node := m.nodes[target.ID]
	previous := node.info

	if err != nil {
		node.info.State = stoppedState
		node.info.Running = false
		node.info.ElapsedMs = 0
		node.info.TimeoutMs = 0
		node.synced = false

		if previous.Running {
			m.events.add(target.ID, "stopped", "is down")
		}

		return nil
	}

	node.info = NodeInfo{
		ID:           target.ID,
		State:        report.State,
		Term:         report.Term,
		Running:      true,
		ElapsedMs:    report.ElapsedMs,
		TimeoutMs:    report.TimeoutMs,
		Controllable: m.controller != nil,
	}

	if node.seen && !previous.Running {
		m.events.add(target.ID, "started", "is back")
	}

	node.seen = true
	node.fetchedAt = m.now()

	resynced := !node.synced || report.Boot != node.boot

	node.boot = report.Boot
	node.synced = true
	node.cursor = report.Last

	if !resynced {
		for _, message := range report.Messages {
			m.handle(message)
		}
	}

	return m.missingPeers(target, report.Peers)
}

func (m *Monitor) handle(message observe.Message) {
	switch message.Kind {
	case observe.KindBecameCandidate:
		m.events.add(message.From, "candidate", fmt.Sprintf("becomes CANDIDATE for term %d", message.Term))
	case observe.KindBecameLeader:
		m.events.add(message.From, "leader", fmt.Sprintf("wins term %d and becomes LEADER", message.Term))
	case observe.KindBecameFollower:
		m.events.add(message.From, "follower", fmt.Sprintf("steps down to FOLLOWER in term %d", message.Term))
	case observe.KindVoteGranted:
		m.events.add(message.From, "vote", fmt.Sprintf("grants vote to %s in term %d", strings.ToUpper(message.To), message.Term))
		m.recorder.Add(message)
	case observe.KindVoteDenied:
		m.events.add(message.From, "denied", fmt.Sprintf("denies vote to %s, it is already in term %d", strings.ToUpper(message.To), message.Term))
		m.recorder.Add(message)
	default:
		m.recorder.Add(message)
	}
}

func (m *Monitor) missingPeers(target Target, known []string) []Peer {
	var missing []Peer

	for _, other := range m.targets {
		if other.ID == target.ID || contains(known, other.ID) {
			continue
		}

		missing = append(missing, Peer{ID: other.ID, Addr: m.peerAddr(other)})
	}

	return missing
}

func (m *Monitor) addPeer(ctx context.Context, target Target, peer Peer) {
	body, err := json.Marshal(map[string]string{"id": peer.ID, "addr": peer.Addr})
	if err != nil {
		return
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.URL+"/peers", bytes.NewReader(body))
	if err != nil {
		return
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := m.client.Do(req)
	if err != nil {
		slog.Debug("add peer", "node", target.ID, "peer", peer.ID, "error", err)
		return
	}

	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent {
		slog.Debug("add peer", "node", target.ID, "peer", peer.ID, "status", resp.StatusCode)
	}
}

func (m *Monitor) fetch(ctx context.Context, target Target) (observe.Report, error) {
	m.mu.Lock()
	cursor := m.nodes[target.ID].cursor
	m.mu.Unlock()

	address := fmt.Sprintf("%s/debug?after=%d", target.URL, cursor)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return observe.Report{}, err
	}

	resp, err := m.client.Do(req)
	if err != nil {
		return observe.Report{}, err
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		return observe.Report{}, fmt.Errorf("%s answered %d", address, resp.StatusCode)
	}

	var report observe.Report
	if err := json.NewDecoder(resp.Body).Decode(&report); err != nil {
		return observe.Report{}, err
	}

	return report, nil
}

func Spawn(ctx context.Context, controller Controller, prefix string, count int) ([]Target, error) {
	peers := make([]Peer, 0, count)

	for number := 1; number <= count; number++ {
		id := prefix + strconv.Itoa(number)
		peers = append(peers, Peer{ID: id, Addr: net.JoinHostPort(id, PeerPort)})
	}

	targets := make([]Target, 0, count)

	for _, peer := range peers {
		if err := controller.Add(ctx, peer.ID, peers); err != nil {
			return nil, fmt.Errorf("start %s: %w", peer.ID, err)
		}

		targets = append(targets, Target{
			ID:  peer.ID,
			URL: "http://" + net.JoinHostPort(peer.ID, DebugPort),
		})
	}

	return targets, nil
}

func withHost(rawURL, host string) (string, error) {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return "", err
	}

	if port := parsed.Port(); port != "" {
		parsed.Host = net.JoinHostPort(host, port)
	} else {
		parsed.Host = host
	}

	return parsed.String(), nil
}

func contains(list []string, value string) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}

	return false
}

type eventBuffer struct {
	mu    sync.Mutex
	last  uint64
	items []Event
}

func (b *eventBuffer) add(node, kind, text string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.last++

	b.items = append(b.items, Event{
		Seq:  b.last,
		At:   time.Now().UnixMilli(),
		Node: node,
		Kind: kind,
		Text: text,
	})

	if len(b.items) > maxEvents {
		b.items = b.items[len(b.items)-maxEvents:]
	}
}

func (b *eventBuffer) since(after uint64) ([]Event, uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()

	events := make([]Event, 0, len(b.items))

	for _, event := range b.items {
		if event.Seq > after {
			events = append(events, event)
		}
	}

	return events, b.last
}
