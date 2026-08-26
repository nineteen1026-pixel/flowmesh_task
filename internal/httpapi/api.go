// Package httpapi exposes the read only operator API of flowmesh. Every
// endpoint answers JSON and every failure carries a machine readable
// error code.
package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"flowmesh/internal/clock"
	"flowmesh/internal/cursor"
	"flowmesh/internal/dag"
	"flowmesh/internal/logbuf"
	"flowmesh/internal/metrics"
	"flowmesh/internal/model"
	"flowmesh/internal/plan"
	"flowmesh/internal/store"
)

// ErrNoStore is returned when an API is built without a run store.
var ErrNoStore = errors.New("httpapi: run store is required")

// Error codes returned in the JSON error body.
const (
	CodeNotFound   = "not_found"
	CodeBadRequest = "bad_request"
	CodeInternal   = "internal"
)

// Config collects the dependencies of the API.
type Config struct {
	Store    *store.Memory
	Metrics  *metrics.Registry
	Logs     *logbuf.Ring
	Workflow *model.Workflow
	Graph    *dag.Graph
	Plan     *plan.Plan
	Clock    clock.Clock
	Static   http.Handler
}

// API serves the read only endpoints.
type API struct {
	store    *store.Memory
	metrics  *metrics.Registry
	logs     *logbuf.Ring
	workflow *model.Workflow
	graph    *dag.Graph
	plan     *plan.Plan
	clock    clock.Clock
	static   http.Handler
}

// New builds an API from its configuration.
func New(cfg Config) (*API, error) {
	if cfg.Store == nil {
		return nil, ErrNoStore
	}
	c := cfg.Clock
	if c == nil {
		c = clock.System()
	}
	met := cfg.Metrics
	if met == nil {
		met = metrics.New()
	}
	logs := cfg.Logs
	if logs == nil {
		logs = logbuf.MustNew(c, 256)
	}
	return &API{
		store:    cfg.Store,
		metrics:  met,
		logs:     logs,
		workflow: cfg.Workflow,
		graph:    cfg.Graph,
		plan:     cfg.Plan,
		clock:    c,
		static:   cfg.Static,
	}, nil
}

// Handler returns the routed http.Handler of the API.
func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/runs", a.handleRuns)
	mux.HandleFunc("GET /api/runs/{id}", a.handleRun)
	mux.HandleFunc("GET /api/graph", a.handleGraph)
	mux.HandleFunc("GET /api/metrics", a.handleMetrics)
	mux.HandleFunc("GET /api/logs", a.handleLogs)
	mux.HandleFunc("GET /api/health", a.handleHealth)
	if a.static != nil {
		mux.Handle("/", a.static)
	}
	return mux
}

// errorBody is the JSON envelope of a failed request.
type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// page describes the pagination footer shared by list endpoints.
type page struct {
	Total      int    `json:"total"`
	Offset     int    `json:"offset"`
	Limit      int    `json:"limit"`
	Returned   int    `json:"returned"`
	NextCursor string `json:"next_cursor,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	body, err := json.Marshal(payload)
	if err != nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":{"code":"internal","message":"failed to encode response"}}`))
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorBody{Error: errorDetail{Code: code, Message: message}})
}

// readCursor resolves the pagination cursor of a request, accepting
// either an opaque `cursor` token or a plain `limit` parameter.
func readCursor(r *http.Request) (cursor.Cursor, error) {
	token := r.URL.Query().Get("cursor")
	if token != "" {
		return cursor.Decode(token)
	}
	limit := cursor.DefaultLimit
	if raw := r.URL.Query().Get("limit"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			return cursor.Cursor{}, &cursor.FormatError{Reason: "limit is not a number"}
		}
		limit = parsed
	}
	offset := 0
	if raw := r.URL.Query().Get("offset"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			return cursor.Cursor{}, &cursor.FormatError{Reason: "offset is not a number"}
		}
		offset = parsed
	}
	return cursor.New(offset, limit)
}

// buildPage assembles the pagination footer for a result window.
func buildPage(c cursor.Cursor, returned, total int) page {
	out := page{Total: total, Offset: c.Offset, Limit: c.Limit, Returned: returned}
	if next, ok := c.Next(returned, total); ok {
		out.NextCursor = next.String()
	}
	return out
}
