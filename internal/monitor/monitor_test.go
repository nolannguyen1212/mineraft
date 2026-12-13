package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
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
	peers    []string
	messages []observe.Message
	added    []map[string]string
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

		if r.Method == http.MethodPost && r.URL.Path == "/peers" {
			var body map[string]string

			_ = json.NewDecoder(r.Body).Decode(&body)

			f.added = append(f.added, body)
			f.peers = append(f.peers, body["id"])

			w.WriteHeader(http.StatusNoContent)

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
			Peers:     f.peers,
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
	peers []Peer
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

func (c *recordingController) Add(_ context.Context, service string, peers []Peer) error {
	c.calls = append(c.calls, "add "+service)
	c.peers = append(c.peers, peers...)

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

func eventTexts(m *Monitor) []string {
	events, _ := m.Events(0)

	texts := make([]string, 0, len(events))

	for _, event := range events {
		texts = append(texts, event.Node+" "+event.Kind+": "+event.Text)
	}

	return texts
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

func TestRoleChangesAndVotesBecomeEvents(t *testing.T) {
	m, node, target := setup(t, nil)

	m.pollNode(context.Background(), target)

	node.set(func(f *fakeNode) {
		f.messages = []observe.Message{
			{Seq: 1, Kind: observe.KindBecameCandidate, From: "raft1", Term: 4},
			{Seq: 2, Kind: observe.KindVote, From: "raft1", To: "raft2", Term: 4},
			{Seq: 3, Kind: observe.KindVoteGranted, From: "raft2", To: "raft1", Term: 4},
			{Seq: 4, Kind: observe.KindVoteDenied, From: "raft3", To: "raft1", Term: 4},
			{Seq: 5, Kind: observe.KindBecameLeader, From: "raft1", Term: 4},
			{Seq: 6, Kind: observe.KindBecameFollower, From: "raft1", Term: 5},
			{Seq: 7, Kind: observe.KindHeartbeat, From: "raft1", To: "raft2", Term: 5},
		}
	})

	m.pollNode(context.Background(), target)

	want := []string{
		"raft1 candidate: becomes CANDIDATE for term 4",
		"raft2 vote: grants vote to RAFT1 in term 4",
		"raft3 denied: denies vote to RAFT1, it is already in term 4",
		"raft1 leader: wins term 4 and becomes LEADER",
		"raft1 follower: steps down to FOLLOWER in term 5",
	}

	got := eventTexts(m)
	if len(got) != len(want) {
		t.Fatalf("events = %v, want %v", got, want)
	}

	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("event %d = %q, want %q", i, got[i], want[i])
		}
	}

	dots, _ := m.Messages(0)
	if len(dots) != 4 {
		t.Fatalf("dot messages = %d, want 4 (vote, granted, denied and the heartbeat)", len(dots))
	}

	for _, dot := range dots {
		if dot.Kind == observe.KindBecameCandidate || dot.Kind == observe.KindBecameLeader || dot.Kind == observe.KindBecameFollower {
			t.Fatalf("role change %q was drawn as a dot", dot.Kind)
		}
	}
}

func TestStoppingAndReturningAreEventsButTheFirstSightingIsNot(t *testing.T) {
	m, node, target := setup(t, nil)

	m.pollNode(context.Background(), target)

	if got := eventTexts(m); len(got) != 0 {
		t.Fatalf("events after the first sighting = %v, want none", got)
	}

	node.set(func(f *fakeNode) { f.down = true })
	m.pollNode(context.Background(), target)
	m.pollNode(context.Background(), target)

	node.set(func(f *fakeNode) { f.down = false })
	m.pollNode(context.Background(), target)

	got := eventTexts(m)
	want := []string{"raft1 stopped: is down", "raft1 started: is back"}

	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestEventsKeepAtMost200(t *testing.T) {
	buffer := &eventBuffer{}

	for range maxEvents + 30 {
		buffer.add("raft1", "vote", "x")
	}

	events, last := buffer.since(0)

	if len(events) != maxEvents || last != maxEvents+30 {
		t.Fatalf("events = %d, last = %d, want %d and %d", len(events), last, maxEvents, maxEvents+30)
	}
}

func TestANodeThatDoesNotKnowAPeerIsToldAboutIt(t *testing.T) {
	first := &fakeNode{state: "follower", term: 1, boot: 1, peers: []string{"raft2"}}
	firstServer := httptest.NewServer(first.handler())
	t.Cleanup(firstServer.Close)

	second := &fakeNode{state: "follower", term: 1, boot: 1, peers: []string{"raft1"}}
	secondServer := httptest.NewServer(second.handler())
	t.Cleanup(secondServer.Close)

	m := New([]Target{
		{ID: "raft1", URL: firstServer.URL},
		{ID: "raft2", URL: secondServer.URL},
		{ID: "raft3", URL: "http://raft3:9090"},
	}, nil)

	m.pollNode(context.Background(), Target{ID: "raft1", URL: firstServer.URL})
	m.pollNode(context.Background(), Target{ID: "raft2", URL: secondServer.URL})

	if len(first.added) != 1 || first.added[0]["id"] != "raft3" || first.added[0]["addr"] != "raft3:8080" {
		t.Fatalf("raft1 was told %v, want raft3 at raft3:8080", first.added)
	}
	if len(second.added) != 1 || second.added[0]["id"] != "raft3" {
		t.Fatalf("raft2 was told %v, want raft3", second.added)
	}

	m.pollNode(context.Background(), Target{ID: "raft1", URL: firstServer.URL})

	if len(first.added) != 1 {
		t.Fatalf("raft1 was told %d times, want once now that it knows raft3", len(first.added))
	}
}

func TestAddNodeCreatesTheNodeAndWatchesIt(t *testing.T) {
	controller := &recordingController{}
	m, _, _ := setup(t, controller)

	added, err := m.AddNode(context.Background())
	if err != nil {
		t.Fatalf("add node: %v", err)
	}

	if added.ID != "raft2" || !added.Controllable {
		t.Fatalf("added = %+v, want the controllable node raft2", added)
	}
	if len(controller.calls) != 1 || controller.calls[0] != "add raft2" {
		t.Fatalf("calls = %v, want one add of raft2", controller.calls)
	}
	if len(controller.peers) != 1 || controller.peers[0].ID != "raft1" || !strings.HasSuffix(controller.peers[0].Addr, ":8080") {
		t.Fatalf("peers given to the new node = %+v, want raft1 on port 8080", controller.peers)
	}

	if nodes := m.Nodes(); len(nodes) != 2 || nodes[1].ID != "raft2" {
		t.Fatalf("nodes = %+v, want raft1 then raft2", nodes)
	}

	if got := eventTexts(m); len(got) != 1 || got[0] != "raft2 added: joins the cluster" {
		t.Fatalf("events = %v, want the join of raft2", got)
	}
}

func TestANodeRegisteredWhileRunningIsWatched(t *testing.T) {
	controller := &recordingController{}
	m, _, _ := setup(t, controller)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		m.Run(ctx, 5*time.Millisecond)
		close(done)
	}()

	deadline := time.Now().Add(5 * time.Second)

	for !m.Nodes()[0].Running {
		if time.Now().After(deadline) {
			t.Fatal("the first node was never seen running")
		}

		time.Sleep(5 * time.Millisecond)
	}

	fresh := &fakeNode{state: "follower", term: 1, boot: 1}
	freshServer := httptest.NewServer(fresh.handler())
	t.Cleanup(freshServer.Close)

	m.mu.Lock()
	m.register(Target{ID: "raft2", URL: freshServer.URL})
	m.startWatching(Target{ID: "raft2", URL: freshServer.URL})
	m.mu.Unlock()

	for !m.Nodes()[1].Running {
		if time.Now().After(deadline) {
			t.Fatal("the node added while running was never seen running")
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

func TestNextNodeIDContinuesTheNumbering(t *testing.T) {
	m := New([]Target{
		{ID: "raft1", URL: "http://raft1:9090"},
		{ID: "raft3", URL: "http://raft3:9090"},
	}, nil)

	if got := m.nextID(); got != "raft4" {
		t.Fatalf("next id = %q, want raft4", got)
	}
}

func TestAddNodeErrors(t *testing.T) {
	disabled, _, _ := setup(t, nil)

	if _, err := disabled.AddNode(context.Background()); !errors.Is(err, ErrControlDisabled) {
		t.Fatalf("err = %v, want %v", err, ErrControlDisabled)
	}

	failing := &recordingController{err: errors.New("docker is down")}
	m, _, _ := setup(t, failing)

	if _, err := m.AddNode(context.Background()); err == nil {
		t.Fatal("add node succeeded, want the controller error")
	}
	if got := len(m.Nodes()); got != 1 {
		t.Fatalf("nodes = %d, want 1 because nothing was added", got)
	}
}

func TestWithHostKeepsThePort(t *testing.T) {
	got, err := withHost("http://raft1:9090", "raft7")
	if err != nil || got != "http://raft7:9090" {
		t.Fatalf("withHost = %q, %v, want http://raft7:9090", got, err)
	}
}

func TestSpawnStartsNodesWithIncreasingIdsThatKnowEachOther(t *testing.T) {
	controller := &recordingController{}

	targets, err := Spawn(context.Background(), controller, "raft", 3)
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}

	if len(controller.calls) != 3 || controller.calls[0] != "add raft1" || controller.calls[1] != "add raft2" || controller.calls[2] != "add raft3" {
		t.Fatalf("calls = %v, want raft1, raft2 and raft3 added in order", controller.calls)
	}

	want := []Target{
		{ID: "raft1", URL: "http://raft1:9090"},
		{ID: "raft2", URL: "http://raft2:9090"},
		{ID: "raft3", URL: "http://raft3:9090"},
	}

	if len(targets) != len(want) {
		t.Fatalf("targets = %+v, want %+v", targets, want)
	}

	for i := range want {
		if targets[i] != want[i] {
			t.Fatalf("target %d = %+v, want %+v", i, targets[i], want[i])
		}
	}

	if len(controller.peers) != 9 || controller.peers[0].ID != "raft1" || controller.peers[0].Addr != "raft1:8080" {
		t.Fatalf("peers = %+v, want every node to be given all three peers on port 8080", controller.peers)
	}
}

func TestSpawnStopsAtTheFirstFailure(t *testing.T) {
	controller := &recordingController{err: errors.New("docker is down")}

	if _, err := Spawn(context.Background(), controller, "raft", 3); err == nil {
		t.Fatal("spawn succeeded, want the controller error")
	}

	if len(controller.calls) != 1 {
		t.Fatalf("calls = %v, want it to stop after the first failure", controller.calls)
	}
}

func TestTheElapsedTimeOfATimerGrowsWithTheAgeOfTheReport(t *testing.T) {
	m, _, target := setup(t, nil)

	start := time.Unix(1000, 0)
	m.now = func() time.Time { return start }

	m.pollNode(context.Background(), target)

	if got := m.Nodes()[0].ElapsedMs; got != 500 {
		t.Fatalf("elapsed right after the poll = %d, want the reported 500", got)
	}

	m.now = func() time.Time { return start.Add(80 * time.Millisecond) }

	if got := m.Nodes()[0].ElapsedMs; got != 580 {
		t.Fatalf("elapsed 80ms later = %d, want 580", got)
	}

	m.now = func() time.Time { return start.Add(time.Hour) }

	if got := m.Nodes()[0].ElapsedMs; got != 3000 {
		t.Fatalf("elapsed an hour later = %d, want it capped at the timeout 3000", got)
	}
}

func TestAStoppedNodeHasNoTimerToAge(t *testing.T) {
	m, node, target := setup(t, nil)

	m.pollNode(context.Background(), target)
	node.set(func(f *fakeNode) { f.down = true })
	m.pollNode(context.Background(), target)

	m.now = func() time.Time { return time.Now().Add(time.Hour) }

	got := m.Nodes()[0]

	if got.ElapsedMs != 0 || got.TimeoutMs != 0 {
		t.Fatalf("timer of a stopped node = %d of %d, want 0 of 0", got.ElapsedMs, got.TimeoutMs)
	}
}
