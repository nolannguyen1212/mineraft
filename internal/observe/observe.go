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

	KindBecameCandidate = "became-candidate"
	KindBecameLeader    = "became-leader"
	KindBecameFollower  = "became-follower"

	maxMessages = 256
	maxPeerBody = 4 << 10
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

func RoleKind(state raft.NodeState) string {
	switch state {
	case raft.Candidate:
		return KindBecameCandidate
	case raft.Leader:
		return KindBecameLeader
	default:
		return KindBecameFollower
	}
}

type Source interface {
	Status() raft.Status
	ElectionTimer() (time.Duration, time.Duration)
	Peers() []raft.NodeID
}

type Members interface {
	AddPeer(id, addr string) error
}

type peerRequest struct {
	ID   string `json:"id"`
	Addr string `json:"addr"`
}

type Report struct {
	ID        string    `json:"id"`
	Boot      int64     `json:"boot"`
	State     string    `json:"state"`
	Term      int64     `json:"term"`
	ElapsedMs int64     `json:"elapsedMs"`
	TimeoutMs int64     `json:"timeoutMs"`
	Peers     []string  `json:"peers"`
	Last      uint64    `json:"last"`
	Messages  []Message `json:"messages"`
}

func Handler(source Source, recorder *Recorder, members Members) http.Handler {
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
			Peers:     source.Peers(),
			Last:      last,
			Messages:  messages,
		})
		if err != nil {
			slog.Error("write debug report", "error", err)
		}
	})

	mux.HandleFunc("POST /peers", func(w http.ResponseWriter, r *http.Request) {
		var req peerRequest

		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxPeerBody)).Decode(&req); err != nil {
			http.Error(w, "body must be {\"id\": ..., \"addr\": ...}", http.StatusBadRequest)
			return
		}

		if req.ID == "" || req.Addr == "" {
			http.Error(w, "id and addr are required", http.StatusBadRequest)
			return
		}

		if err := members.AddPeer(req.ID, req.Addr); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.WriteHeader(http.StatusNoContent)
	})

	return mux
}
