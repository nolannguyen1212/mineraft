package docker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeEngine struct {
	mu          sync.Mutex
	requests    []string
	filters     string
	containers  string
	stopCode    int
	startCode   int
	createBody  map[string]any
	createdName string
	deleted     []string
}

func (f *fakeEngine) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		f.requests = append(f.requests, r.Method+" "+r.URL.Path)

		switch {
		case r.URL.Path == "/containers/json":
			f.filters = r.URL.Query().Get("filters")

			_, _ = w.Write([]byte(f.containers))
		case r.URL.Path == "/containers/self/json":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Config": map[string]any{
					"Image":  "mineraft-cluster",
					"Labels": map[string]string{composeProjectLabel: "mineraft", composeServiceLabel: "cluster"},
				},
				"NetworkSettings": map[string]any{
					"Networks": map[string]any{"mineraft_default": map[string]any{}},
				},
			})
		case r.URL.Path == "/containers/create":
			f.createdName = r.URL.Query().Get("name")
			_ = json.NewDecoder(r.Body).Decode(&f.createBody)

			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"Id":"new1"}`))
		case r.Method == http.MethodDelete:
			f.deleted = append(f.deleted, r.URL.Path)
			w.WriteHeader(http.StatusNoContent)
		case strings.HasSuffix(r.URL.Path, "/stop"):
			w.WriteHeader(f.stopCode)
		case strings.HasSuffix(r.URL.Path, "/start"):
			w.WriteHeader(f.startCode)
		default:
			http.NotFound(w, r)
		}
	})
}

func newFakeEngine(t *testing.T, settings NodeSettings) (*Engine, *fakeEngine) {
	t.Helper()

	fake := &fakeEngine{
		containers: `[{"Id":"abc123"}]`,
		stopCode:   http.StatusNoContent,
		startCode:  http.StatusNoContent,
	}

	server := httptest.NewServer(fake.handler())
	t.Cleanup(server.Close)

	engine := New(server.URL, server.Client(), settings)

	if err := engine.Prepare(context.Background(), "self"); err != nil {
		t.Fatalf("prepare: %v", err)
	}

	return engine, fake
}

func envOf(t *testing.T, fake *fakeEngine) map[string]bool {
	t.Helper()

	env := map[string]bool{}

	for _, entry := range fake.createBody["Env"].([]any) {
		env[entry.(string)] = true
	}

	return env
}

func TestAddCreatesAndStartsANodeFromTheImageOfThisContainer(t *testing.T) {
	engine, fake := newFakeEngine(t, NodeSettings{
		DebugAddr:         ":9090",
		ElectionTimeout:   3 * time.Second,
		HeartbeatInterval: time.Second,
		RPCTimeout:        500 * time.Millisecond,
	})

	peers := []Peer{
		{ID: "raft1", Addr: "raft1:8080"},
		{ID: "raft2", Addr: "raft2:8080"},
		{ID: "raft3", Addr: "raft3:8080"},
	}

	if err := engine.Add(context.Background(), "raft2", peers); err != nil {
		t.Fatalf("add: %v", err)
	}

	if fake.createdName != "raft2" {
		t.Fatalf("container name = %q, want the node id raft2", fake.createdName)
	}
	if fake.createBody["Image"] != "mineraft-cluster" {
		t.Fatalf("image = %v, want the image of this container", fake.createBody["Image"])
	}

	env := envOf(t, fake)

	for _, want := range []string{
		"NODE_ID=raft2",
		"PEERS=raft1=raft1:8080,raft3=raft3:8080",
		"DATA_DIR=/data",
		"DEBUG_ADDR=:9090",
		"ELECTION_TIMEOUT=3s",
		"HEARTBEAT_INTERVAL=1s",
		"RPC_TIMEOUT=500ms",
	} {
		if !env[want] {
			t.Fatalf("env = %v, want %q", env, want)
		}
	}

	hostConfig := fake.createBody["HostConfig"].(map[string]any)
	if hostConfig["NetworkMode"] != "mineraft_default" {
		t.Fatalf("network = %v, want the network of this container", hostConfig["NetworkMode"])
	}

	endpoints := fake.createBody["NetworkingConfig"].(map[string]any)["EndpointsConfig"].(map[string]any)
	aliases := endpoints["mineraft_default"].(map[string]any)["Aliases"].([]any)
	if len(aliases) != 1 || aliases[0] != "raft2" {
		t.Fatalf("aliases = %v, want [raft2] so the other nodes can reach it by name", aliases)
	}

	if last := fake.requests[len(fake.requests)-1]; last != "POST /containers/new1/start" {
		t.Fatalf("last request = %q, want the start of the new container", last)
	}
}

func TestSettingsLeftAtZeroKeepTheDefaultsOfTheNode(t *testing.T) {
	engine, fake := newFakeEngine(t, NodeSettings{})

	if err := engine.Add(context.Background(), "raft1", nil); err != nil {
		t.Fatalf("add: %v", err)
	}

	for entry := range envOf(t, fake) {
		for _, name := range []string{"DEBUG_ADDR=", "ELECTION_TIMEOUT=", "HEARTBEAT_INTERVAL=", "RPC_TIMEOUT="} {
			if strings.HasPrefix(entry, name) {
				t.Fatalf("env has %q, want the default of the node to apply", entry)
			}
		}
	}
}

func TestAddedNodesJoinTheComposeProjectOfThisContainerUnderTheirOwnName(t *testing.T) {
	engine, fake := newFakeEngine(t, NodeSettings{})

	if err := engine.Add(context.Background(), "raft1", nil); err != nil {
		t.Fatalf("add: %v", err)
	}

	labels := fake.createBody["Labels"].(map[string]any)

	if labels[nodeLabel] != "raft1" {
		t.Fatalf("labels = %v, want %s=raft1", labels, nodeLabel)
	}
	if labels[composeProjectLabel] != "mineraft" {
		t.Fatalf("labels = %v, want the compose project of this container, mineraft", labels)
	}
	if labels[composeServiceLabel] != "raft1" {
		t.Fatalf("labels = %v, want the compose service to be the node id and not %q, the one the image carries", labels, "cluster")
	}
}

func TestOutsideComposeTheComposeLabelsOfTheImageAreEmptied(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/containers/self/json":
			_, _ = w.Write([]byte(`{"Config":{"Image":"x","Labels":{}},"NetworkSettings":{"Networks":{"bridge":{}}}}`))
		case "/containers/create":
			var body map[string]any

			_ = json.NewDecoder(r.Body).Decode(&body)

			labels := body["Labels"].(map[string]any)
			if labels[composeProjectLabel] != "" {
				http.Error(w, "project label should be empty", http.StatusBadRequest)
				return
			}

			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"Id":"new1"}`))
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	t.Cleanup(server.Close)

	engine := New(server.URL, server.Client(), NodeSettings{})

	if err := engine.Prepare(context.Background(), "self"); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if err := engine.Add(context.Background(), "raft1", nil); err != nil {
		t.Fatalf("add: %v", err)
	}
}

func TestAddNeedsPrepare(t *testing.T) {
	engine := New("http://unused", http.DefaultClient, NodeSettings{})

	if err := engine.Add(context.Background(), "raft1", nil); err == nil {
		t.Fatal("add succeeded without prepare, want an error")
	}
}

func TestPrepareNeedsANetwork(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"Config":{"Image":"x"},"NetworkSettings":{"Networks":{}}}`))
	}))
	t.Cleanup(server.Close)

	engine := New(server.URL, server.Client(), NodeSettings{})

	if err := engine.Prepare(context.Background(), "self"); err == nil {
		t.Fatal("prepare succeeded for a container with no network, want an error")
	}
}

func TestStopFindsTheContainerByItsLabel(t *testing.T) {
	engine, fake := newFakeEngine(t, NodeSettings{})

	if err := engine.Stop(context.Background(), "raft2"); err != nil {
		t.Fatalf("stop: %v", err)
	}

	if last := fake.requests[len(fake.requests)-1]; last != "POST /containers/abc123/stop" {
		t.Fatalf("last request = %q, want a stop of abc123", last)
	}
	if !strings.Contains(fake.filters, nodeLabel+"=raft2") {
		t.Fatalf("filters = %s, want the label %s=raft2", fake.filters, nodeLabel)
	}
}

func TestStartIsSentToTheContainer(t *testing.T) {
	engine, fake := newFakeEngine(t, NodeSettings{})

	if err := engine.Start(context.Background(), "raft2"); err != nil {
		t.Fatalf("start: %v", err)
	}

	if last := fake.requests[len(fake.requests)-1]; last != "POST /containers/abc123/start" {
		t.Fatalf("last request = %q, want a start of abc123", last)
	}
}

func TestAContainerAlreadyInTheWantedStateIsNotAnError(t *testing.T) {
	engine, fake := newFakeEngine(t, NodeSettings{})
	fake.stopCode = http.StatusNotModified
	fake.startCode = http.StatusNotModified

	if err := engine.Stop(context.Background(), "raft2"); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if err := engine.Start(context.Background(), "raft2"); err != nil {
		t.Fatalf("start: %v", err)
	}
}

func TestMissingContainerAndDockerErrorsAreReported(t *testing.T) {
	engine, fake := newFakeEngine(t, NodeSettings{})

	fake.containers = "[]"
	if err := engine.Stop(context.Background(), "raft2"); !errors.Is(err, ErrNoContainer) {
		t.Fatalf("err = %v, want %v", err, ErrNoContainer)
	}

	fake.containers = `[{"Id":"abc123"}]`
	fake.stopCode = http.StatusInternalServerError
	if err := engine.Stop(context.Background(), "raft2"); err == nil {
		t.Fatal("stop succeeded after a docker error, want an error")
	}
}

func TestCleanupRemovesEveryNodeItStartedAndAnyLeftover(t *testing.T) {
	engine, fake := newFakeEngine(t, NodeSettings{})
	fake.containers = `[{"Id":"one"},{"Id":"two"},{"Id":"three"}]`

	if err := engine.Cleanup(context.Background()); err != nil {
		t.Fatalf("cleanup: %v", err)
	}

	want := []string{"/containers/one", "/containers/two", "/containers/three"}

	if len(fake.deleted) != len(want) {
		t.Fatalf("deleted = %v, want %v", fake.deleted, want)
	}

	for i := range want {
		if fake.deleted[i] != want[i] {
			t.Fatalf("deleted = %v, want %v", fake.deleted, want)
		}
	}

	if !strings.Contains(fake.filters, `"`+nodeLabel+`"`) || strings.Contains(fake.filters, nodeLabel+"=") {
		t.Fatalf("filters = %s, want every container with the label %s whatever its value", fake.filters, nodeLabel)
	}
}
