package ui

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nolannguyen1212/mineraft/internal/monitor"
	"github.com/nolannguyen1212/mineraft/internal/observe"
)

type fakeMonitor struct {
	calls []string
	err   error
}

func (f *fakeMonitor) Nodes() []monitor.NodeInfo {
	return []monitor.NodeInfo{
		{ID: "raft1", State: "leader", Term: 3, Running: true, ElapsedMs: 100, TimeoutMs: 3000, Controllable: true},
		{ID: "raft2", State: "stopped", Term: 3},
	}
}

func (f *fakeMonitor) Messages(after uint64) ([]observe.Message, uint64) {
	all := []observe.Message{
		{Seq: 1, Kind: observe.KindHeartbeat, From: "raft1", To: "raft2", Term: 3},
		{Seq: 2, Kind: observe.KindHeartbeatReply, From: "raft2", To: "raft1", Term: 3},
	}

	messages := []observe.Message{}

	for _, message := range all {
		if message.Seq > after {
			messages = append(messages, message)
		}
	}

	return messages, 2
}

func (f *fakeMonitor) Stop(_ context.Context, id string) error {
	f.calls = append(f.calls, "stop "+id)
	return f.err
}

func (f *fakeMonitor) Start(_ context.Context, id string) error {
	f.calls = append(f.calls, "start "+id)
	return f.err
}

func newServer(t *testing.T, m Monitor) *httptest.Server {
	t.Helper()

	server := httptest.NewServer(Handler(m, 400*time.Millisecond))
	t.Cleanup(server.Close)

	return server
}

func get(t *testing.T, url string) (*http.Response, []byte) {
	t.Helper()

	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("get %s: %v", url, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", url, err)
	}

	return resp, body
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

func TestPageIsServed(t *testing.T) {
	server := newServer(t, &fakeMonitor{})

	resp, body := get(t, server.URL+"/")

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if got := resp.Header.Get("Content-Type"); !strings.HasPrefix(got, "text/html") {
		t.Fatalf("content type = %q, want text/html", got)
	}
	if !strings.Contains(string(body), `id="scene"`) {
		t.Fatal("page does not contain the scene")
	}
}

func TestListNodes(t *testing.T) {
	server := newServer(t, &fakeMonitor{})

	resp, body := get(t, server.URL+"/api/nodes")

	var nodes []monitor.NodeInfo
	if err := json.Unmarshal(body, &nodes); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}

	if resp.StatusCode != http.StatusOK || len(nodes) != 2 {
		t.Fatalf("status = %d, nodes = %d, want 200 and 2", resp.StatusCode, len(nodes))
	}
	if nodes[0].ID != "raft1" || nodes[0].State != "leader" || !nodes[0].Controllable {
		t.Fatalf("first node = %+v, want the controllable leader raft1", nodes[0])
	}
}

func TestMessagesAreListedFilteredAndTimed(t *testing.T) {
	server := newServer(t, &fakeMonitor{})

	type response struct {
		Last     uint64            `json:"last"`
		TravelMs int64             `json:"travelMs"`
		Messages []observe.Message `json:"messages"`
	}

	var all response

	_, body := get(t, server.URL+"/api/messages")
	if err := json.Unmarshal(body, &all); err != nil {
		t.Fatalf("decode: %v", err)
	}

	if len(all.Messages) != 2 || all.Last != 2 || all.TravelMs != 400 {
		t.Fatalf("response = %+v, want 2 messages, last 2 and 400ms of travel", all)
	}

	var none response

	_, body = get(t, server.URL+"/api/messages?after=2")
	if err := json.Unmarshal(body, &none); err != nil {
		t.Fatalf("decode: %v", err)
	}

	if none.Messages == nil || len(none.Messages) != 0 {
		t.Fatalf("messages = %v, want an empty list", none.Messages)
	}
}

func TestMessagesRejectABadSequence(t *testing.T) {
	server := newServer(t, &fakeMonitor{})

	resp, _ := get(t, server.URL+"/api/messages?after=abc")

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
}

func TestStopAndStartAreForwarded(t *testing.T) {
	fake := &fakeMonitor{}
	server := newServer(t, fake)

	if resp := post(t, server.URL+"/api/nodes/raft2/stop"); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("stop status = %d, want 204", resp.StatusCode)
	}
	if resp := post(t, server.URL+"/api/nodes/raft2/start"); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("start status = %d, want 204", resp.StatusCode)
	}

	if len(fake.calls) != 2 || fake.calls[0] != "stop raft2" || fake.calls[1] != "start raft2" {
		t.Fatalf("calls = %v, want stop then start of raft2", fake.calls)
	}
}

func TestErrorsBecomeStatusCodes(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want int
	}{
		{
			name: "unknown node",
			err:  monitor.ErrUnknownNode,
			want: http.StatusNotFound,
		},
		{
			name: "no container",
			err:  monitor.ErrNoContainer,
			want: http.StatusNotFound,
		},
		{
			name: "control disabled",
			err:  monitor.ErrControlDisabled,
			want: http.StatusNotImplemented,
		},
		{
			name: "docker failure",
			err:  errors.New("docker is down"),
			want: http.StatusBadGateway,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := newServer(t, &fakeMonitor{err: tt.err})

			if resp := post(t, server.URL+"/api/nodes/raft1/stop"); resp.StatusCode != tt.want {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tt.want)
			}
		})
	}
}
