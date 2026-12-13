package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/nolannguyen1212/mineraft/internal/observe"
)

type fakeNode struct {
	mu       sync.Mutex
	state    string
	term     int64
	boot     int64
	messages []observe.Message
	down     bool
}

func (f *fakeNode) set(change func(*fakeNode)) {
	f.mu.Lock()
	defer f.mu.Unlock()

	change(f)
}

func (f *fakeNode) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		if f.down {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}

		after, _ := strconv.ParseUint(r.URL.Query().Get("after"), 10, 64)

		report := observe.Report{
			ID:        "ignored",
			Boot:      f.boot,
			State:     f.state,
			Term:      f.term,
			ElapsedMs: 500,
			TimeoutMs: 3000,
			Messages:  []observe.Message{},
		}

		for _, message := range f.messages {
			report.Last = message.Seq

			if message.Seq > after {
				report.Messages = append(report.Messages, message)
			}
		}

		_ = json.NewEncoder(w).Encode(report)
	})
}

type recordingController struct {
	calls []string
	err   error
}

func (c *recordingController) Stop(_ context.Context, service string) error {
	c.calls = append(c.calls, "stop "+service)
	return c.err
}

func (c *recordingController) Start(_ context.Context, service string) error {
	c.calls = append(c.calls, "start "+service)
	return c.err
}

func setup(t *testing.T, controller Controller) (*Monitor, *fakeNode, Target) {
	t.Helper()

	node := &fakeNode{
		state: "follower",
		term:  2,
		boot:  100,
	}

	server := httptest.NewServer(node.handler())
	t.Cleanup(server.Close)

	target := Target{
		ID:  "raft1",
		URL: server.URL,
	}

	return New([]Target{target}, controller), node, target
}

func TestNodesStartStoppedUntilTheyAnswer(t *testing.T) {
	m, _, _ := setup(t, nil)

	nodes := m.Nodes()

	if len(nodes) != 1 || nodes[0].Running || nodes[0].State != "stopped" {
		t.Fatalf("nodes = %+v, want one stopped node", nodes)
	}
}

func TestPollingShowsTheStateOfARealNode(t *testing.T) {
	m, _, target := setup(t, nil)

	m.pollNode(context.Background(), target)

	got := m.Nodes()[0]

	if !got.Running || got.State != "follower" || got.Term != 2 {
		t.Fatalf("node = %+v, want a running follower in term 2", got)
	}
	if got.ElapsedMs != 500 || got.TimeoutMs != 3000 {
		t.Fatalf("timer = %d of %d, want 500 of 3000", got.ElapsedMs, got.TimeoutMs)
	}
	if got.ID != "raft1" {
		t.Fatalf("id = %q, want the configured id raft1", got.ID)
	}
}

func TestOldMessagesAreSkippedAndNewOnesAreCollected(t *testing.T) {
	m, node, target := setup(t, nil)

	node.set(func(f *fakeNode) {
		f.messages = []observe.Message{
			{Seq: 1, Kind: observe.KindHeartbeat, From: "raft1", To: "raft2"},
			{Seq: 2, Kind: observe.KindHeartbeatReply, From: "raft2", To: "raft1"},
		}
	})

	m.pollNode(context.Background(), target)

	if messages, _ := m.Messages(0); len(messages) != 0 {
		t.Fatalf("messages after the first poll = %+v, want the backlog skipped", messages)
	}

	node.set(func(f *fakeNode) {
		f.messages = append(f.messages, observe.Message{Seq: 3, Kind: observe.KindHeartbeat, From: "raft1", To: "raft3"})
	})

	m.pollNode(context.Background(), target)
	m.pollNode(context.Background(), target)

	messages, last := m.Messages(0)

	if len(messages) != 1 || messages[0].To != "raft3" || messages[0].Seq != 1 {
		t.Fatalf("messages = %+v, want the new heartbeat once with the monitor's own sequence", messages)
	}
	if last != 1 {
		t.Fatalf("last = %d, want 1", last)
	}
}

func TestAnUnreachableNodeIsShownStoppedAndKeepsItsTerm(t *testing.T) {
	m, node, target := setup(t, nil)

	m.pollNode(context.Background(), target)
	node.set(func(f *fakeNode) { f.down = true })
	m.pollNode(context.Background(), target)

	got := m.Nodes()[0]

	if got.Running || got.State != "stopped" || got.Term != 2 {
		t.Fatalf("node = %+v, want stopped in its last known term 2", got)
	}
	if got.ElapsedMs != 0 || got.TimeoutMs != 0 {
		t.Fatalf("timer = %d of %d, want none for a stopped node", got.ElapsedMs, got.TimeoutMs)
	}
}

func TestARestartedNodeDoesNotReplayItsMessages(t *testing.T) {
	m, node, target := setup(t, nil)

	node.set(func(f *fakeNode) {
		f.messages = []observe.Message{{Seq: 1, Kind: observe.KindHeartbeat}}
	})
	m.pollNode(context.Background(), target)

	node.set(func(f *fakeNode) {
		f.down = true
	})
	m.pollNode(context.Background(), target)

	node.set(func(f *fakeNode) {
		f.down = false
		f.boot = 200
		f.messages = []observe.Message{
			{Seq: 1, Kind: observe.KindHeartbeat},
			{Seq: 2, Kind: observe.KindHeartbeat},
		}
	})
	m.pollNode(context.Background(), target)

	if messages, _ := m.Messages(0); len(messages) != 0 {
		t.Fatalf("messages = %+v, want none replayed after a restart", messages)
	}

	if got := m.Nodes()[0]; !got.Running {
		t.Fatalf("node = %+v, want it running again", got)
	}
}

func TestRunKeepsPollingUntilTheContextEnds(t *testing.T) {
	m, node, _ := setup(t, nil)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		m.Run(ctx, 5*time.Millisecond)
		close(done)
	}()

	deadline := time.Now().Add(5 * time.Second)

	for !m.Nodes()[0].Running {
		if time.Now().After(deadline) {
			t.Fatal("the node was never seen running")
		}

		time.Sleep(5 * time.Millisecond)
	}

	node.set(func(f *fakeNode) { f.state = "leader" })

	for m.Nodes()[0].State != "leader" {
		if time.Now().After(deadline) {
			t.Fatal("the new state was never seen")
		}

		time.Sleep(5 * time.Millisecond)
	}

	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("run did not stop with its context")
	}
}

func TestStopAndStartGoThroughTheController(t *testing.T) {
	controller := &recordingController{}
	m, _, _ := setup(t, controller)

	if !m.Nodes()[0].Controllable {
		t.Fatal("node is not controllable, want true with a controller")
	}

	if err := m.Stop(context.Background(), "raft1"); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if err := m.Start(context.Background(), "raft1"); err != nil {
		t.Fatalf("start: %v", err)
	}

	if len(controller.calls) != 2 || controller.calls[0] != "stop raft1" || controller.calls[1] != "start raft1" {
		t.Fatalf("calls = %v, want stop then start of raft1", controller.calls)
	}
}

func TestControlErrors(t *testing.T) {
	m, _, _ := setup(t, nil)

	if m.Nodes()[0].Controllable {
		t.Fatal("node is controllable, want false without a controller")
	}
	if err := m.Stop(context.Background(), "raft1"); !errors.Is(err, ErrControlDisabled) {
		t.Fatalf("stop err = %v, want %v", err, ErrControlDisabled)
	}
	if err := m.Start(context.Background(), "missing"); !errors.Is(err, ErrUnknownNode) {
		t.Fatalf("start err = %v, want %v", err, ErrUnknownNode)
	}

	failing := &recordingController{err: errors.New("docker is down")}
	withController, _, _ := setup(t, failing)

	if err := withController.Stop(context.Background(), "raft1"); err == nil {
		t.Fatal("stop succeeded, want the controller error")
	}
}

func TestParseTargets(t *testing.T) {
	targets, err := ParseTargets(" raft1=http://raft1:9090/ , raft2=http://raft2:9090,, ")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}

	want := []Target{
		{ID: "raft1", URL: "http://raft1:9090"},
		{ID: "raft2", URL: "http://raft2:9090"},
	}

	if len(targets) != len(want) {
		t.Fatalf("targets = %+v, want %+v", targets, want)
	}

	for i := range want {
		if targets[i] != want[i] {
			t.Fatalf("target %d = %+v, want %+v", i, targets[i], want[i])
		}
	}
}

func TestParseTargetsRejectsBadInput(t *testing.T) {
	for _, list := range []string{"", " , ", "raft1", "raft1=", "=http://x"} {
		if _, err := ParseTargets(list); err == nil {
			t.Fatalf("ParseTargets(%q) succeeded, want an error", list)
		}
	}
}
