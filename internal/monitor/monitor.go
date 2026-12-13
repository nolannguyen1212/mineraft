package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/nolannguyen1212/mineraft/internal/observe"
)

var (
	ErrUnknownNode     = errors.New("unknown node")
	ErrControlDisabled = errors.New("stopping and starting nodes is not enabled")
)

const (
	stoppedState = "stopped"
	fetchTimeout = 400 * time.Millisecond
)

type Target struct {
	ID  string
	URL string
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

type Controller interface {
	Stop(ctx context.Context, service string) error
	Start(ctx context.Context, service string) error
}

type tracked struct {
	info   NodeInfo
	boot   int64
	cursor uint64
	synced bool
}

type Monitor struct {
	targets    []Target
	client     *http.Client
	controller Controller
	recorder   *observe.Recorder

	mu    sync.Mutex
	nodes map[string]*tracked
}

func New(targets []Target, controller Controller) *Monitor {
	m := &Monitor{
		targets:    targets,
		client:     &http.Client{Timeout: fetchTimeout},
		controller: controller,
		recorder:   &observe.Recorder{},
		nodes:      make(map[string]*tracked, len(targets)),
	}

	for _, target := range targets {
		m.nodes[target.ID] = &tracked{
			info: NodeInfo{
				ID:           target.ID,
				State:        stoppedState,
				Controllable: controller != nil,
			},
		}
	}

	return m
}

func (m *Monitor) Run(ctx context.Context, interval time.Duration) {
	var wg sync.WaitGroup

	for _, target := range m.targets {
		wg.Go(func() {
			m.watch(ctx, target, interval)
		})
	}

	wg.Wait()
}

func (m *Monitor) Nodes() []NodeInfo {
	m.mu.Lock()
	defer m.mu.Unlock()

	nodes := make([]NodeInfo, 0, len(m.targets))

	for _, target := range m.targets {
		nodes = append(nodes, m.nodes[target.ID].info)
	}

	return nodes
}

func (m *Monitor) Messages(after uint64) ([]observe.Message, uint64) {
	return m.recorder.Since(after)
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

func (m *Monitor) check(id string) error {
	if _, ok := m.nodes[id]; !ok {
		return ErrUnknownNode
	}

	if m.controller == nil {
		return ErrControlDisabled
	}

	return nil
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
	defer m.mu.Unlock()

	node := m.nodes[target.ID]

	if err != nil {
		node.info.State = stoppedState
		node.info.Running = false
		node.info.ElapsedMs = 0
		node.info.TimeoutMs = 0
		node.synced = false

		return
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

	resynced := !node.synced || report.Boot != node.boot

	node.boot = report.Boot
	node.synced = true
	node.cursor = report.Last

	if resynced {
		return
	}

	for _, message := range report.Messages {
		m.recorder.Add(message)
	}
}

func (m *Monitor) fetch(ctx context.Context, target Target) (observe.Report, error) {
	m.mu.Lock()
	cursor := m.nodes[target.ID].cursor
	m.mu.Unlock()

	url := fmt.Sprintf("%s/debug?after=%d", target.URL, cursor)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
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
		return observe.Report{}, fmt.Errorf("%s answered %d", url, resp.StatusCode)
	}

	var report observe.Report
	if err := json.NewDecoder(resp.Body).Decode(&report); err != nil {
		return observe.Report{}, err
	}

	return report, nil
}

func ParseTargets(list string) ([]Target, error) {
	var targets []Target

	for _, entry := range strings.Split(list, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}

		id, address, ok := strings.Cut(entry, "=")
		if !ok || id == "" || address == "" {
			return nil, fmt.Errorf("node %q is not id=url", entry)
		}

		targets = append(targets, Target{
			ID:  id,
			URL: strings.TrimRight(address, "/"),
		})
	}

	if len(targets) == 0 {
		return nil, errors.New("no nodes given")
	}

	return targets, nil
}
