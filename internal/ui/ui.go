package ui

import (
	_ "embed"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/nolannguyen1212/mineraft/internal/cluster"
)

//go:embed index.html
var page []byte

type handler struct {
	cluster *cluster.Cluster
}

func Handler(c *cluster.Cluster) http.Handler {
	h := &handler{cluster: c}
	mux := http.NewServeMux()

	mux.HandleFunc("GET /{$}", h.page)
	mux.HandleFunc("GET /api/nodes", h.list)
	mux.HandleFunc("GET /api/messages", h.messages)
	mux.HandleFunc("POST /api/nodes", h.add)
	mux.HandleFunc("POST /api/nodes/{id}/stop", h.stop)
	mux.HandleFunc("POST /api/nodes/{id}/start", h.start)

	return mux
}

func (h *handler) page(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")

	if _, err := w.Write(page); err != nil {
		slog.Error("write page", "error", err)
	}
}

func (h *handler) list(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.cluster.Nodes())
}

func (h *handler) messages(w http.ResponseWriter, r *http.Request) {
	var after uint64

	if param := r.URL.Query().Get("after"); param != "" {
		parsed, err := strconv.ParseUint(param, 10, 64)
		if err != nil {
			http.Error(w, "after must be a number", http.StatusBadRequest)
			return
		}

		after = parsed
	}

	messages, last := h.cluster.Messages(after)

	writeJSON(w, http.StatusOK, struct {
		Last     uint64            `json:"last"`
		TravelMs int64             `json:"travelMs"`
		Messages []cluster.Message `json:"messages"`
	}{
		Last:     last,
		TravelMs: h.cluster.Latency().Milliseconds(),
		Messages: messages,
	})
}

func (h *handler) add(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusCreated, h.cluster.Add())
}

func (h *handler) stop(w http.ResponseWriter, r *http.Request) {
	h.change(w, h.cluster.Stop(r.PathValue("id")))
}

func (h *handler) start(w http.ResponseWriter, r *http.Request) {
	h.change(w, h.cluster.Start(r.PathValue("id")))
}

func (h *handler) change(w http.ResponseWriter, err error) {
	if errors.Is(err, cluster.ErrUnknownNode) {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(value); err != nil {
		slog.Error("write json", "error", err)
	}
}
