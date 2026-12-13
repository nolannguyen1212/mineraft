package ui

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nolannguyen1212/mineraft/internal/cluster"
	"github.com/nolannguyen1212/mineraft/internal/raft"
)

func newServer(t *testing.T) *httptest.Server {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	server := httptest.NewServer(Handler(cluster.New(ctx, 3, raft.Config{
		ElectionTimeout:   100 * time.Millisecond,
		HeartbeatInterval: 10 * time.Millisecond,
	}, 2*time.Millisecond)))
	t.Cleanup(server.Close)

	return server
}

func post(t *testing.T, url string) *http.Response {
	t.Helper()

	resp, err := http.Post(url, "", nil)
	if err != nil {
		t.Fatalf("post %s: %v", url, err)
	}

	t.Cleanup(func() {
		_ = resp.Body.Close()
	})

	return resp
}

func nodes(t *testing.T, server *httptest.Server) []cluster.NodeInfo {
	t.Helper()

	resp, err := http.Get(server.URL + "/api/nodes")
	if err != nil {
		t.Fatalf("get nodes: %v", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	var result []cluster.NodeInfo
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("decode nodes: %v", err)
	}

	return result
}

func TestPageIsServed(t *testing.T) {
	server := newServer(t)

	resp, err := http.Get(server.URL + "/")
	if err != nil {
		t.Fatalf("get page: %v", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read page: %v", err)
	}

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if got := resp.Header.Get("Content-Type"); !strings.HasPrefix(got, "text/html") {
		t.Fatalf("content type = %q, want text/html", got)
	}
	if !strings.Contains(string(body), `id="add"`) {
		t.Fatal("page does not contain the add node button")
	}
}

func TestListNodes(t *testing.T) {
	server := newServer(t)

	got := nodes(t, server)

	if len(got) != 3 {
		t.Fatalf("nodes = %d, want 3", len(got))
	}
	if got[0].ID != "n1" || !got[0].Running {
		t.Fatalf("first node = %+v, want n1 running", got[0])
	}
}

func TestAddNode(t *testing.T) {
	server := newServer(t)

	resp := post(t, server.URL+"/api/nodes")

	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("status = %d, want 201", resp.StatusCode)
	}
	if got := len(nodes(t, server)); got != 4 {
		t.Fatalf("nodes = %d, want 4", got)
	}
}

func TestStopAndStartNode(t *testing.T) {
	server := newServer(t)

	if resp := post(t, server.URL+"/api/nodes/n2/stop"); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("stop status = %d, want 204", resp.StatusCode)
	}
	if got := nodes(t, server)[1]; got.Running || got.State != "stopped" {
		t.Fatalf("n2 after stop = %+v, want stopped", got)
	}

	if resp := post(t, server.URL+"/api/nodes/n2/start"); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("start status = %d, want 204", resp.StatusCode)
	}
	if got := nodes(t, server)[1]; !got.Running {
		t.Fatalf("n2 after start = %+v, want running", got)
	}
}

func TestUnknownNodeIsNotFound(t *testing.T) {
	server := newServer(t)

	for _, action := range []string{"stop", "start"} {
		resp := post(t, server.URL+"/api/nodes/missing/"+action)

		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("%s status = %d, want 404", action, resp.StatusCode)
		}
	}
}

type messagesResponse struct {
	Last     uint64            `json:"last"`
	TravelMs int64             `json:"travelMs"`
	Messages []cluster.Message `json:"messages"`
}

func messages(t *testing.T, url string) (*http.Response, messagesResponse) {
	t.Helper()

	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("get messages: %v", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	var result messagesResponse
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
			t.Fatalf("decode messages: %v", err)
		}
	}

	return resp, result
}

func TestMessagesAreListedAndFiltered(t *testing.T) {
	server := newServer(t)

	var first messagesResponse

	deadline := time.Now().Add(5 * time.Second)

	for time.Now().Before(deadline) {
		_, first = messages(t, server.URL+"/api/messages")
		if len(first.Messages) > 0 {
			break
		}

		time.Sleep(10 * time.Millisecond)
	}

	if len(first.Messages) == 0 {
		t.Fatal("no messages were recorded")
	}

	if first.TravelMs != 2 {
		t.Fatalf("travelMs = %d, want 2", first.TravelMs)
	}

	_, none := messages(t, server.URL+"/api/messages?after=999999999")
	if len(none.Messages) != 0 {
		t.Fatalf("messages after a huge sequence = %d, want 0", len(none.Messages))
	}
	if none.Messages == nil {
		t.Fatal("messages = null, want an empty list")
	}
}

func TestMessagesRejectABadSequence(t *testing.T) {
	server := newServer(t)

	resp, _ := messages(t, server.URL+"/api/messages?after=abc")

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
}
