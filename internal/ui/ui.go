package ui

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/nolannguyen1212/mineraft/internal/docker"
	"github.com/nolannguyen1212/mineraft/internal/monitor"
	"github.com/nolannguyen1212/mineraft/internal/observe"
)

//go:embed index.html
var page []byte

type Monitor interface {
	Nodes() []monitor.NodeInfo
	Messages(after uint64) ([]observe.Message, uint64)
	Events(after uint64) ([]monitor.Event, uint64)
	AddNode(ctx context.Context) (monitor.NodeInfo, error)
	Stop(ctx context.Context, id string) error
	Start(ctx context.Context, id string) error
}

type handler struct {
	monitor Monitor
	travel  time.Duration
}

func Handler(m Monitor, travel time.Duration) http.Handler {
	h := &handler{
		monitor: m,
		travel:  travel,
	}
	mux := http.NewServeMux()

	mux.HandleFunc("GET /{$}", h.page)
	mux.HandleFunc("GET /api/nodes", h.list)
	mux.HandleFunc("GET /api/messages", h.messages)
	mux.HandleFunc("GET /api/events", h.events)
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
	writeJSON(w, http.StatusOK, h.monitor.Nodes())
}

func (h *handler) messages(w http.ResponseWriter, r *http.Request) {
	after, ok := afterParam(w, r)
	if !ok {
		return
	}

	messages, last := h.monitor.Messages(after)

	writeJSON(w, http.StatusOK, struct {
		Last     uint64            `json:"last"`
		TravelMs int64             `json:"travelMs"`
		Messages []observe.Message `json:"messages"`
	}{
		Last:     last,
		TravelMs: h.travel.Milliseconds(),
		Messages: messages,
	})
}

func (h *handler) events(w http.ResponseWriter, r *http.Request) {
	after, ok := afterParam(w, r)
	if !ok {
		return
	}

	events, last := h.monitor.Events(after)

	writeJSON(w, http.StatusOK, struct {
		Last   uint64          `json:"last"`
		Events []monitor.Event `json:"events"`
	}{
		Last:   last,
		Events: events,
	})
}

func (h *handler) add(w http.ResponseWriter, r *http.Request) {
	node, err := h.monitor.AddNode(r.Context())
	if err != nil {
		fail(w, err)
		return
	}

	writeJSON(w, http.StatusCreated, node)
}

func afterParam(w http.ResponseWriter, r *http.Request) (uint64, bool) {
	param := r.URL.Query().Get("after")
	if param == "" {
		return 0, true
	}

	after, err := strconv.ParseUint(param, 10, 64)
	if err != nil {
		http.Error(w, "after must be a number", http.StatusBadRequest)
		return 0, false
	}

	return after, true
}

func (h *handler) stop(w http.ResponseWriter, r *http.Request) {
	change(w, h.monitor.Stop(r.Context(), r.PathValue("id")))
}

func (h *handler) start(w http.ResponseWriter, r *http.Request) {
	change(w, h.monitor.Start(r.Context(), r.PathValue("id")))
}

func change(w http.ResponseWriter, err error) {
	if err == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	fail(w, err)
}

func fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, monitor.ErrUnknownNode), errors.Is(err, docker.ErrNoContainer):
		http.Error(w, err.Error(), http.StatusNotFound)
	case errors.Is(err, monitor.ErrControlDisabled):
		http.Error(w, err.Error(), http.StatusNotImplemented)
	default:
		http.Error(w, err.Error(), http.StatusBadGateway)
	}
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(value); err != nil {
		slog.Error("write json", "error", err)
	}
}
