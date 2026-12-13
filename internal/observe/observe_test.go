package observe

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nolannguyen1212/mineraft/internal/raft"
)

type fakeSource struct{}

func (fakeSource) Status() raft.Status {
	return raft.Status{
		ID:    "raft1",
		Term:  4,
		State: raft.Leader,
	}
}

func (fakeSource) ElectionTimer() (time.Duration, time.Duration) {
	return 1200 * time.Millisecond, 3500 * time.Millisecond
}

func (fakeSource) Peers() []raft.NodeID {
	return []raft.NodeID{"raft2", "raft3"}
}

type fakeMembers struct {
	added []string
	err   error
}

func (f *fakeMembers) AddPeer(id, addr string) error {
	f.added = append(f.added, id+"="+addr)
	return f.err
}

func get(t *testing.T, url string) (*http.Response, Report) {
	t.Helper()

	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	var report Report
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&report); err != nil {
			t.Fatalf("decode: %v", err)
		}
	}

	return resp, report
}

func TestRecorderKeepsOrderAndLimit(t *testing.T) {
	var recorder Recorder

	for range maxMessages + 50 {
		recorder.Add(Message{Kind: KindHeartbeat})
	}

	messages, last := recorder.Since(0)

	if len(messages) != maxMessages {
		t.Fatalf("messages = %d, want %d", len(messages), maxMessages)
	}
	if last != maxMessages+50 {
		t.Fatalf("last = %d, want %d", last, maxMessages+50)
	}
	if messages[0].Seq != 51 {
		t.Fatalf("oldest seq = %d, want 51", messages[0].Seq)
	}

	newer, _ := recorder.Since(last - 2)
	if len(newer) != 2 {
		t.Fatalf("messages after %d = %d, want 2", last-2, len(newer))
	}
}

func TestRecorderIgnoresAddOnNil(_ *testing.T) {
	var recorder *Recorder

	recorder.Add(Message{Kind: KindHeartbeat})
}

func TestHandlerReportsStateAndMessages(t *testing.T) {
	recorder := &Recorder{}
	recorder.Add(Message{Kind: KindHeartbeat, From: "raft1", To: "raft2", Term: 4})
	recorder.Add(Message{Kind: KindHeartbeatReply, From: "raft2", To: "raft1", Term: 4})

	server := httptest.NewServer(Handler(fakeSource{}, recorder, &fakeMembers{}))
	t.Cleanup(server.Close)

	resp, report := get(t, server.URL+"/debug")

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if report.ID != "raft1" || report.State != "leader" || report.Term != 4 {
		t.Fatalf("report = %+v, want raft1 leader in term 4", report)
	}
	if report.ElapsedMs != 1200 || report.TimeoutMs != 3500 {
		t.Fatalf("timer = %d of %d, want 1200 of 3500", report.ElapsedMs, report.TimeoutMs)
	}
	if len(report.Peers) != 2 || report.Peers[0] != "raft2" || report.Peers[1] != "raft3" {
		t.Fatalf("peers = %v, want [raft2 raft3]", report.Peers)
	}
	if report.Boot == 0 {
		t.Fatal("boot is zero, want the process start time")
	}
	if len(report.Messages) != 2 || report.Last != 2 {
		t.Fatalf("messages = %d, last = %d, want 2 and 2", len(report.Messages), report.Last)
	}

	_, filtered := get(t, server.URL+"/debug?after=1")
	if len(filtered.Messages) != 1 || filtered.Messages[0].Kind != KindHeartbeatReply {
		t.Fatalf("messages after 1 = %+v, want only the reply", filtered.Messages)
	}

	_, none := get(t, server.URL+"/debug?after=2")
	if none.Messages == nil || len(none.Messages) != 0 {
		t.Fatalf("messages after 2 = %v, want an empty list", none.Messages)
	}
}

func TestHandlerRejectsABadSequence(t *testing.T) {
	server := httptest.NewServer(Handler(fakeSource{}, &Recorder{}, &fakeMembers{}))
	t.Cleanup(server.Close)

	resp, _ := get(t, server.URL+"/debug?after=abc")

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
}

func post(t *testing.T, url, body string) int {
	t.Helper()

	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	return resp.StatusCode
}

func TestHandlerAddsAPeer(t *testing.T) {
	members := &fakeMembers{}

	server := httptest.NewServer(Handler(fakeSource{}, &Recorder{}, members))
	t.Cleanup(server.Close)

	if got := post(t, server.URL+"/peers", `{"id":"raft4","addr":"raft4:8080"}`); got != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", got)
	}

	if len(members.added) != 1 || members.added[0] != "raft4=raft4:8080" {
		t.Fatalf("added = %v, want [raft4=raft4:8080]", members.added)
	}
}

func TestHandlerRejectsBadPeers(t *testing.T) {
	members := &fakeMembers{}

	server := httptest.NewServer(Handler(fakeSource{}, &Recorder{}, members))
	t.Cleanup(server.Close)

	for _, body := range []string{"", "not json", `{"id":"raft4"}`, `{"addr":"raft4:8080"}`} {
		if got := post(t, server.URL+"/peers", body); got != http.StatusBadRequest {
			t.Fatalf("status for %q = %d, want 400", body, got)
		}
	}

	if len(members.added) != 0 {
		t.Fatalf("added = %v, want nothing for bad requests", members.added)
	}
}

func TestHandlerReportsAFailureToAddAPeer(t *testing.T) {
	members := &fakeMembers{err: errors.New("cannot dial")}

	server := httptest.NewServer(Handler(fakeSource{}, &Recorder{}, members))
	t.Cleanup(server.Close)

	if got := post(t, server.URL+"/peers", `{"id":"raft4","addr":"raft4:8080"}`); got != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", got)
	}
}

func TestRoleKind(t *testing.T) {
	tests := map[raft.NodeState]string{
		raft.Follower:  KindBecameFollower,
		raft.Candidate: KindBecameCandidate,
		raft.Leader:    KindBecameLeader,
	}

	for state, want := range tests {
		if got := RoleKind(state); got != want {
			t.Fatalf("RoleKind(%v) = %q, want %q", state, got, want)
		}
	}
}
