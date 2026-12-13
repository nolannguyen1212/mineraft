package observe

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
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

	server := httptest.NewServer(Handler(fakeSource{}, recorder))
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
	server := httptest.NewServer(Handler(fakeSource{}, &Recorder{}))
	t.Cleanup(server.Close)

	resp, _ := get(t, server.URL+"/debug?after=abc")

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
}
