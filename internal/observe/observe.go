package observe

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/nolannguyen1212/mineraft/internal/raft"
)

const (
	KindHeartbeat      = "heartbeat"
	KindHeartbeatReply = "heartbeat-reply"
	KindVote           = "vote"
	KindVoteGranted    = "vote-granted"
	KindVoteDenied     = "vote-denied"

	maxMessages = 256
)

type Message struct {
	Seq  uint64 `json:"seq"`
	Kind string `json:"kind"`
	From string `json:"from"`
	To   string `json:"to"`
	Term int64  `json:"term"`
}

type Recorder struct {
	mu    sync.Mutex
	last  uint64
	items []Message
}

func (r *Recorder) Add(message Message) {
	if r == nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.last++
	message.Seq = r.last

	r.items = append(r.items, message)
	if len(r.items) > maxMessages {
		r.items = r.items[len(r.items)-maxMessages:]
	}
}

func (r *Recorder) Since(after uint64) ([]Message, uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	messages := make([]Message, 0, len(r.items))

	for _, message := range r.items {
		if message.Seq > after {
			messages = append(messages, message)
		}
	}

	return messages, r.last
}

type Source interface {
	Status() raft.Status
	ElectionTimer() (time.Duration, time.Duration)
}

type Report struct {
	ID        string    `json:"id"`
	Boot      int64     `json:"boot"`
	State     string    `json:"state"`
	Term      int64     `json:"term"`
	ElapsedMs int64     `json:"elapsedMs"`
	TimeoutMs int64     `json:"timeoutMs"`
	Last      uint64    `json:"last"`
	Messages  []Message `json:"messages"`
}

func Handler(source Source, recorder *Recorder) http.Handler {
	boot := time.Now().UnixNano()
	mux := http.NewServeMux()

	mux.HandleFunc("GET /debug", func(w http.ResponseWriter, r *http.Request) {
		var after uint64

		if param := r.URL.Query().Get("after"); param != "" {
			parsed, err := strconv.ParseUint(param, 10, 64)
			if err != nil {
				http.Error(w, "after must be a number", http.StatusBadRequest)
				return
			}

			after = parsed
		}

		status := source.Status()
		elapsed, timeout := source.ElectionTimer()
		messages, last := recorder.Since(after)

		w.Header().Set("Content-Type", "application/json")

		err := json.NewEncoder(w).Encode(Report{
			ID:        status.ID,
			Boot:      boot,
			State:     status.State.String(),
			Term:      status.Term,
			ElapsedMs: elapsed.Milliseconds(),
			TimeoutMs: timeout.Milliseconds(),
			Last:      last,
			Messages:  messages,
		})
		if err != nil {
			slog.Error("write debug report", "error", err)
		}
	})

	return mux
}
