package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

type fakeDocker struct {
	mu        sync.Mutex
	requests  []string
	filters   string
	list      string
	stopCode  int
	labels    map[string]string
	notFound  bool
	startCode int
}

func (f *fakeDocker) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		f.requests = append(f.requests, r.Method+" "+r.URL.Path)

		switch {
		case r.URL.Path == "/containers/json":
			f.filters = r.URL.Query().Get("filters")

			if f.notFound {
				_, _ = w.Write([]byte("[]"))
				return
			}

			_, _ = w.Write([]byte(f.list))
		case r.URL.Path == "/containers/ui-container/json":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Config": map[string]any{"Labels": f.labels},
			})
		case strings.HasSuffix(r.URL.Path, "/stop"):
			w.WriteHeader(f.stopCode)
		case strings.HasSuffix(r.URL.Path, "/start"):
			w.WriteHeader(f.startCode)
		default:
			http.NotFound(w, r)
		}
	})
}

func newFakeDocker(t *testing.T) (*Docker, *fakeDocker) {
	t.Helper()

	fake := &fakeDocker{
		list:      `[{"Id":"abc123"}]`,
		stopCode:  http.StatusNoContent,
		startCode: http.StatusNoContent,
		labels:    map[string]string{composeProjectLabel: "mineraft"},
	}

	server := httptest.NewServer(fake.handler())
	t.Cleanup(server.Close)

	return NewDocker(server.URL, server.Client()), fake
}

func TestStopFindsTheContainerOfTheService(t *testing.T) {
	docker, fake := newFakeDocker(t)

	if err := docker.Stop(context.Background(), "raft2"); err != nil {
		t.Fatalf("stop: %v", err)
	}

	if len(fake.requests) != 2 || fake.requests[1] != "POST /containers/abc123/stop" {
		t.Fatalf("requests = %v, want a lookup then a stop of abc123", fake.requests)
	}
	if !strings.Contains(fake.filters, composeServiceLabel+"=raft2") {
		t.Fatalf("filters = %s, want the raft2 service label", fake.filters)
	}
}

func TestStartIsSentToTheContainer(t *testing.T) {
	docker, fake := newFakeDocker(t)

	if err := docker.Start(context.Background(), "raft2"); err != nil {
		t.Fatalf("start: %v", err)
	}

	if fake.requests[len(fake.requests)-1] != "POST /containers/abc123/start" {
		t.Fatalf("requests = %v, want a start of abc123", fake.requests)
	}
}

func TestAContainerThatIsAlreadyInTheWantedStateIsNotAnError(t *testing.T) {
	docker, fake := newFakeDocker(t)
	fake.stopCode = http.StatusNotModified
	fake.startCode = http.StatusNotModified

	if err := docker.Stop(context.Background(), "raft2"); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if err := docker.Start(context.Background(), "raft2"); err != nil {
		t.Fatalf("start: %v", err)
	}
}

func TestMissingContainerAndDockerErrorsAreReported(t *testing.T) {
	docker, fake := newFakeDocker(t)

	fake.notFound = true
	if err := docker.Stop(context.Background(), "raft2"); !errors.Is(err, ErrNoContainer) {
		t.Fatalf("err = %v, want %v", err, ErrNoContainer)
	}

	fake.notFound = false
	fake.stopCode = http.StatusInternalServerError
	if err := docker.Stop(context.Background(), "raft2"); err == nil {
		t.Fatal("stop succeeded after a docker error, want an error")
	}
}

func TestTheComposeProjectOfThisContainerIsUsedInTheLookup(t *testing.T) {
	docker, fake := newFakeDocker(t)

	if err := docker.DetectProject(context.Background(), "ui-container"); err != nil {
		t.Fatalf("detect project: %v", err)
	}

	if err := docker.Stop(context.Background(), "raft2"); err != nil {
		t.Fatalf("stop: %v", err)
	}

	if !strings.Contains(fake.filters, composeProjectLabel+"=mineraft") {
		t.Fatalf("filters = %s, want the mineraft project label", fake.filters)
	}
}
