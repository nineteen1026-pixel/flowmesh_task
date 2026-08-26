package httpapi

import (
	"errors"
	"net/http"
	"time"

	"flowmesh/internal/logbuf"
	"flowmesh/internal/model"
	"flowmesh/internal/plan"
	"flowmesh/internal/state"
	"flowmesh/internal/store"
)

// runSummary is the compact representation used by the list endpoint.
type runSummary struct {
	ID         string       `json:"id"`
	Workflow   string       `json:"workflow"`
	Version    string       `json:"version"`
	State      state.State  `json:"state"`
	CreatedAt  time.Time    `json:"created_at"`
	StartedAt  time.Time    `json:"started_at,omitempty"`
	FinishedAt time.Time    `json:"finished_at,omitempty"`
	DurationMS int64        `json:"duration_ms"`
	Counts     model.Counts `json:"counts"`
	Error      string       `json:"error,omitempty"`
}

// overview aggregates every stored run for the header of the operator
// view.
type overview struct {
	Total     int `json:"total"`
	Succeeded int `json:"succeeded"`
	Failed    int `json:"failed"`
	Running   int `json:"running"`
	Pending   int `json:"pending"`
	Skipped   int `json:"skipped"`
	Cancelled int `json:"cancelled"`
}

type runsResponse struct {
	Runs     []runSummary `json:"runs"`
	Page     page         `json:"page"`
	Overview overview     `json:"overview"`
}

type taskDetail struct {
	Name       string      `json:"name"`
	Type       string      `json:"type"`
	State      state.State `json:"state"`
	Batch      int         `json:"batch"`
	Attempts   int         `json:"attempts"`
	DurationMS int64       `json:"duration_ms"`
	StartedAt  time.Time   `json:"started_at,omitempty"`
	FinishedAt time.Time   `json:"finished_at,omitempty"`
	Error      string      `json:"error,omitempty"`
	SkipReason string      `json:"skip_reason,omitempty"`
	Deps       []string    `json:"deps,omitempty"`
}

type runResponse struct {
	Run   runSummary        `json:"run"`
	Tasks []taskDetail      `json:"tasks"`
	Vars  map[string]string `json:"vars,omitempty"`
}

type graphNode struct {
	Name  string   `json:"name"`
	Type  string   `json:"type"`
	Batch int      `json:"batch"`
	Deps  []string `json:"deps,omitempty"`
	When  string   `json:"when,omitempty"`
}

type graphEdge struct {
	From string `json:"from"`
	To   string `json:"to"`
}

type graphResponse struct {
	Workflow string      `json:"workflow"`
	Version  string      `json:"version"`
	Nodes    []graphNode `json:"nodes"`
	Edges    []graphEdge `json:"edges"`
	Batches  [][]string  `json:"batches"`
	Stats    plan.Stats  `json:"stats"`
}

type logsResponse struct {
	Entries []logbuf.Entry `json:"entries"`
	Page    page           `json:"page"`
	Evicted uint64         `json:"evicted"`
}

type healthResponse struct {
	Status string    `json:"status"`
	Time   time.Time `json:"time"`
	Runs   int       `json:"runs"`
}

func (a *API) handleRuns(w http.ResponseWriter, r *http.Request) {
	c, err := readCursor(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, CodeBadRequest, err.Error())
		return
	}
	all := a.store.List()
	if wanted := r.URL.Query().Get("state"); wanted != "" {
		parsed, parseErr := state.Parse(wanted)
		if parseErr != nil {
			writeError(w, http.StatusBadRequest, CodeBadRequest, parseErr.Error())
			return
		}
		filtered := make([]*model.Run, 0, len(all))
		for _, run := range all {
			if run.State == parsed {
				filtered = append(filtered, run)
			}
		}
		all = filtered
	}
	if wanted := r.URL.Query().Get("workflow"); wanted != "" {
		filtered := make([]*model.Run, 0, len(all))
		for _, run := range all {
			if run.Workflow == wanted {
				filtered = append(filtered, run)
			}
		}
		all = filtered
	}

	from, to := c.Window(len(all))
	window := all[from:to]
	resp := runsResponse{
		Runs:     make([]runSummary, 0, len(window)),
		Page:     buildPage(c, len(window), len(all)),
		Overview: summarize(a.store.List()),
	}
	for _, run := range window {
		resp.Runs = append(resp.Runs, toSummary(run))
	}
	writeJSON(w, http.StatusOK, resp)
}

func (a *API) handleRun(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, CodeBadRequest, "run id is required")
		return
	}
	run, err := a.store.Get(id)
	if err != nil {
		var notFound *store.NotFoundError
		if errors.As(err, &notFound) {
			writeError(w, http.StatusNotFound, CodeNotFound, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, CodeInternal, err.Error())
		return
	}
	resp := runResponse{Run: toSummary(run), Vars: run.Vars}
	for _, task := range run.Tasks {
		resp.Tasks = append(resp.Tasks, taskDetail{
			Name:       task.Name,
			Type:       task.Type,
			State:      task.State,
			Batch:      task.Batch,
			Attempts:   task.Attempts,
			DurationMS: task.Duration().Milliseconds(),
			StartedAt:  task.StartedAt,
			FinishedAt: task.FinishedAt,
			Error:      task.Error,
			SkipReason: task.SkipReason,
			Deps:       task.Deps,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

func (a *API) handleGraph(w http.ResponseWriter, r *http.Request) {
	if a.workflow == nil || a.graph == nil || a.plan == nil {
		writeError(w, http.StatusNotFound, CodeNotFound, "no workflow is loaded")
		return
	}
	resp := graphResponse{
		Workflow: a.workflow.Name,
		Version:  a.workflow.Version,
		Stats:    a.plan.Stats(),
	}
	for _, task := range a.workflow.Tasks {
		batch, err := a.plan.BatchOf(task.Name)
		if err != nil {
			writeError(w, http.StatusInternalServerError, CodeInternal, err.Error())
			return
		}
		resp.Nodes = append(resp.Nodes, graphNode{
			Name:  task.Name,
			Type:  task.Type,
			Batch: batch,
			Deps:  task.Deps,
			When:  task.When,
		})
	}
	for _, edge := range a.graph.Edges() {
		resp.Edges = append(resp.Edges, graphEdge{From: edge.From, To: edge.To})
	}
	for _, batch := range a.plan.Batches() {
		resp.Batches = append(resp.Batches, batch.Nodes)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (a *API) handleMetrics(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, a.metrics.Snapshot())
}

func (a *API) handleLogs(w http.ResponseWriter, r *http.Request) {
	c, err := readCursor(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, CodeBadRequest, err.Error())
		return
	}
	filter := logbuf.Filter{
		RunID:    r.URL.Query().Get("run_id"),
		TaskID:   r.URL.Query().Get("task_id"),
		Contains: r.URL.Query().Get("q"),
	}
	if level := r.URL.Query().Get("level"); level != "" {
		if !logbuf.ValidLevel(logbuf.Level(level)) {
			writeError(w, http.StatusBadRequest, CodeBadRequest, "unknown log level "+level)
			return
		}
		filter.MinLevel = logbuf.Level(level)
	}
	entries := a.logs.Newest(filter)
	from, to := c.Window(len(entries))
	window := entries[from:to]
	writeJSON(w, http.StatusOK, logsResponse{
		Entries: window,
		Page:    buildPage(c, len(window), len(entries)),
		Evicted: a.logs.Evicted(),
	})
}

func (a *API) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, healthResponse{
		Status: "ok",
		Time:   a.clock.Now(),
		Runs:   a.store.Len(),
	})
}

func toSummary(run *model.Run) runSummary {
	return runSummary{
		ID:         run.ID,
		Workflow:   run.Workflow,
		Version:    run.Version,
		State:      run.State,
		CreatedAt:  run.CreatedAt,
		StartedAt:  run.StartedAt,
		FinishedAt: run.FinishedAt,
		DurationMS: run.Duration().Milliseconds(),
		Counts:     run.Counts(),
		Error:      run.Error,
	}
}

func summarize(runs []*model.Run) overview {
	out := overview{Total: len(runs)}
	for _, run := range runs {
		switch run.State {
		case state.Succeeded:
			out.Succeeded++
		case state.Failed:
			out.Failed++
		case state.Running, state.Ready:
			out.Running++
		case state.Pending:
			out.Pending++
		case state.Skipped:
			out.Skipped++
		case state.Cancelled:
			out.Cancelled++
		}
	}
	return out
}
