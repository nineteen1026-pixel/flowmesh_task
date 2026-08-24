package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"flowmesh/internal/clock"
	"flowmesh/internal/cursor"
	"flowmesh/internal/logbuf"
	"flowmesh/internal/metrics"
	"flowmesh/internal/model"
	"flowmesh/internal/plan"
	"flowmesh/internal/state"
	"flowmesh/internal/store"
)

func testWorkflow() *model.Workflow {
	return &model.Workflow{
		Name:        "ingest",
		Version:     "1.0.0",
		MaxParallel: 2,
		Tasks: []model.Task{
			{Name: "a", Type: "extract"},
			{Name: "b", Type: "transform", Deps: []string{"a"}, When: `mode == "full"`},
			{Name: "c", Type: "load", Deps: []string{"b"}},
		},
	}
}

func testRun(id string, s state.State) *model.Run {
	at := time.Unix(1700000000, 0).UTC()
	return &model.Run{
		ID:         id,
		Workflow:   "ingest",
		Version:    "1.0.0",
		State:      s,
		CreatedAt:  at,
		StartedAt:  at,
		FinishedAt: at.Add(1500 * time.Millisecond),
		Vars:       map[string]string{"mode": "full"},
		Tasks: []model.TaskRun{
			{Name: "a", Type: "extract", State: state.Succeeded, Attempts: 1,
				StartedAt: at, FinishedAt: at.Add(500 * time.Millisecond)},
			{Name: "b", Type: "transform", State: state.Skipped, Batch: 1, SkipReason: "condition false", Deps: []string{"a"}},
			{Name: "c", Type: "load", State: s, Batch: 2, Deps: []string{"b"}},
		},
	}
}

func newAPI(t *testing.T, runs ...*model.Run) *API {
	t.Helper()
	fake := clock.NewFake()
	memory := store.MustNewMemory(16)
	for _, run := range runs {
		if err := memory.Save(run); err != nil {
			t.Fatalf("Save error: %v", err)
		}
	}
	wf := testWorkflow()
	graph, err := wf.Graph()
	if err != nil {
		t.Fatalf("Graph error: %v", err)
	}
	execPlan, err := plan.Build(graph)
	if err != nil {
		t.Fatalf("plan.Build error: %v", err)
	}
	logs := logbuf.MustNew(fake, 32)
	logs.Infof("r1", "a", "task started")
	logs.Errorf("r1", "c", "task failed")
	logs.Append(logbuf.LevelDebug, "r2", "", "noise")

	met := metrics.New()
	_ = met.Add("tasks_started", 3)
	_ = met.Observe("task_duration_ms", 12)

	api, err := New(Config{
		Store:    memory,
		Metrics:  met,
		Logs:     logs,
		Workflow: wf,
		Graph:    graph,
		Plan:     execPlan,
		Clock:    fake,
	})
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	return api
}

func do(t *testing.T, api *API, target string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	api.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
	return rec
}

func decode(t *testing.T, rec *httptest.ResponseRecorder, into any) {
	t.Helper()
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("Content-Type = %q", ct)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), into); err != nil {
		t.Fatalf("decode error: %v (body %s)", err, rec.Body.String())
	}
}

func TestNewRequiresStore(t *testing.T) {
	if _, err := New(Config{}); !errors.Is(err, ErrNoStore) {
		t.Fatalf("New without a store error = %v", err)
	}
}

func TestRunsEndpoint(t *testing.T) {
	api := newAPI(t, testRun("r1", state.Succeeded), testRun("r2", state.Failed))
	rec := do(t, api, "/api/runs")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	var body runsResponse
	decode(t, rec, &body)
	if len(body.Runs) != 2 || body.Runs[0].ID != "r2" {
		t.Fatalf("runs = %+v", body.Runs)
	}
	if body.Page.Total != 2 || body.Page.Returned != 2 || body.Page.NextCursor != "" {
		t.Fatalf("page = %+v", body.Page)
	}
	if body.Overview.Total != 2 || body.Overview.Succeeded != 1 || body.Overview.Failed != 1 {
		t.Fatalf("overview = %+v", body.Overview)
	}
	if body.Runs[0].DurationMS != 1500 {
		t.Fatalf("duration = %d", body.Runs[0].DurationMS)
	}
	if body.Runs[0].Counts.Total != 3 {
		t.Fatalf("counts = %+v", body.Runs[0].Counts)
	}
}

func TestRunsFilters(t *testing.T) {
	api := newAPI(t, testRun("r1", state.Succeeded), testRun("r2", state.Failed))

	var body runsResponse
	decode(t, do(t, api, "/api/runs?state=failed"), &body)
	if len(body.Runs) != 1 || body.Runs[0].ID != "r2" {
		t.Fatalf("state filter = %+v", body.Runs)
	}
	if body.Overview.Total != 2 {
		t.Fatalf("overview should cover every run, got %+v", body.Overview)
	}

	decode(t, do(t, api, "/api/runs?workflow=ingest"), &body)
	if len(body.Runs) != 2 {
		t.Fatalf("workflow filter = %+v", body.Runs)
	}
	decode(t, do(t, api, "/api/runs?workflow=other"), &body)
	if len(body.Runs) != 0 {
		t.Fatalf("unknown workflow filter = %+v", body.Runs)
	}

	rec := do(t, api, "/api/runs?state=bogus")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad state status = %d", rec.Code)
	}
}

func TestRunsPagination(t *testing.T) {
	api := newAPI(t, testRun("r1", state.Succeeded), testRun("r2", state.Succeeded), testRun("r3", state.Succeeded))

	var first runsResponse
	decode(t, do(t, api, "/api/runs?limit=2"), &first)
	if len(first.Runs) != 2 || first.Page.NextCursor == "" {
		t.Fatalf("first page = %+v", first.Page)
	}
	var second runsResponse
	decode(t, do(t, api, "/api/runs?cursor="+first.Page.NextCursor), &second)
	if len(second.Runs) != 1 || second.Runs[0].ID != "r1" {
		t.Fatalf("second page = %+v", second.Runs)
	}
	if second.Page.NextCursor != "" {
		t.Fatalf("last page still advertises a cursor")
	}

	var offsetPage runsResponse
	decode(t, do(t, api, "/api/runs?offset=1&limit=1"), &offsetPage)
	if len(offsetPage.Runs) != 1 || offsetPage.Runs[0].ID != "r2" {
		t.Fatalf("offset page = %+v", offsetPage.Runs)
	}
}

// TestRunsFullWalkVisitsEveryRunOnce drives a cursor-only walk of
// /api/runs and asserts that every run is returned exactly once and
// that the walk terminates without a runaway cursor. It covers the
// offset-cursor fix end to end through the public HTTP API.
func TestRunsFullWalkVisitsEveryRunOnce(t *testing.T) {
	runs := []*model.Run{
		testRun("r1", state.Succeeded),
		testRun("r2", state.Succeeded),
		testRun("r3", state.Succeeded),
		testRun("r4", state.Succeeded),
		testRun("r5", state.Succeeded),
	}
	api := newAPI(t, runs...)

	for _, limit := range []int{1, 2, 3, 5, 50} {
		t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
			seen := make(map[string]int)
			var order []string
			target := fmt.Sprintf("/api/runs?limit=%d", limit)
			for step := 0; step < 50; step++ {
				var body runsResponse
				decode(t, do(t, api, target), &body)
				for _, r := range body.Runs {
					seen[r.ID]++
					order = append(order, r.ID)
				}
				if body.Page.NextCursor == "" {
					break
				}
				target = "/api/runs?cursor=" + body.Page.NextCursor
			}
			if len(order) != len(runs) {
				t.Fatalf("limit=%d visited %d runs, want %d (order=%v)", limit, len(order), len(runs), order)
			}
			for _, r := range runs {
				if seen[r.ID] != 1 {
					t.Errorf("limit=%d: run %s visited %d times (order=%v)", limit, r.ID, seen[r.ID], order)
				}
			}
			// newest first
			if order[0] != "r5" || order[len(order)-1] != "r1" {
				t.Errorf("limit=%d: walk order not newest-first: %v", limit, order)
			}
		})
	}
}

func TestRunsBadPagination(t *testing.T) {
	api := newAPI(t, testRun("r1", state.Succeeded))
	for _, target := range []string{
		"/api/runs?limit=abc",
		"/api/runs?offset=abc",
		"/api/runs?limit=0",
		"/api/runs?limit=99999",
		"/api/runs?cursor=notacursor",
	} {
		rec := do(t, api, target)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s status = %d, want 400", target, rec.Code)
		}
		var body errorBody
		decode(t, rec, &body)
		if body.Error.Code != CodeBadRequest {
			t.Errorf("%s error code = %q", target, body.Error.Code)
		}
	}
}

func TestRunDetail(t *testing.T) {
	api := newAPI(t, testRun("r1", state.Succeeded))
	rec := do(t, api, "/api/runs/r1")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	var body runResponse
	decode(t, rec, &body)
	if body.Run.ID != "r1" || len(body.Tasks) != 3 {
		t.Fatalf("body = %+v", body)
	}
	if body.Tasks[0].DurationMS != 500 {
		t.Fatalf("task duration = %d", body.Tasks[0].DurationMS)
	}
	if body.Tasks[1].SkipReason != "condition false" {
		t.Fatalf("skip reason = %q", body.Tasks[1].SkipReason)
	}
	if body.Vars["mode"] != "full" {
		t.Fatalf("vars = %v", body.Vars)
	}
}

func TestRunDetailNotFound(t *testing.T) {
	api := newAPI(t)
	rec := do(t, api, "/api/runs/nope")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d", rec.Code)
	}
	var body errorBody
	decode(t, rec, &body)
	if body.Error.Code != CodeNotFound {
		t.Fatalf("error = %+v", body.Error)
	}
}

func TestGraphEndpoint(t *testing.T) {
	api := newAPI(t)
	rec := do(t, api, "/api/graph")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	var body graphResponse
	decode(t, rec, &body)
	if body.Workflow != "ingest" || body.Version != "1.0.0" {
		t.Fatalf("header = %+v", body)
	}
	if len(body.Nodes) != 3 || len(body.Edges) != 2 || len(body.Batches) != 3 {
		t.Fatalf("graph = %d nodes, %d edges, %d batches", len(body.Nodes), len(body.Edges), len(body.Batches))
	}
	if body.Nodes[1].When == "" || body.Nodes[2].Batch != 2 {
		t.Fatalf("nodes = %+v", body.Nodes)
	}
	if body.Stats.CriticalPath != 3 || body.Stats.Width != 1 {
		t.Fatalf("stats = %+v", body.Stats)
	}
}

func TestGraphEndpointWithoutWorkflow(t *testing.T) {
	api, err := New(Config{Store: store.MustNewMemory(4)})
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	rec := do(t, api, "/api/graph")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestMetricsEndpoint(t *testing.T) {
	api := newAPI(t)
	rec := do(t, api, "/api/metrics")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	var body metrics.Snapshot
	decode(t, rec, &body)
	if value, ok := body.Counter("tasks_started"); !ok || value != 3 {
		t.Fatalf("counter = %d, %v", value, ok)
	}
	if h, ok := body.Histogram("task_duration_ms"); !ok || h.Count != 1 {
		t.Fatalf("histogram = %+v", h)
	}
}

func TestLogsEndpoint(t *testing.T) {
	api := newAPI(t)
	rec := do(t, api, "/api/logs")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	var body logsResponse
	decode(t, rec, &body)
	if len(body.Entries) != 3 {
		t.Fatalf("entries = %+v", body.Entries)
	}
	if body.Entries[0].Seq != 3 {
		t.Fatalf("logs are not newest first: %+v", body.Entries)
	}
	if body.Page.Total != 3 {
		t.Fatalf("page = %+v", body.Page)
	}
}

func TestLogsFilters(t *testing.T) {
	api := newAPI(t)
	var body logsResponse

	decode(t, do(t, api, "/api/logs?run_id=r1"), &body)
	if len(body.Entries) != 2 {
		t.Fatalf("run filter = %+v", body.Entries)
	}
	decode(t, do(t, api, "/api/logs?task_id=c"), &body)
	if len(body.Entries) != 1 {
		t.Fatalf("task filter = %+v", body.Entries)
	}
	decode(t, do(t, api, "/api/logs?level=error"), &body)
	if len(body.Entries) != 1 {
		t.Fatalf("level filter = %+v", body.Entries)
	}
	decode(t, do(t, api, "/api/logs?q=started"), &body)
	if len(body.Entries) != 1 {
		t.Fatalf("contains filter = %+v", body.Entries)
	}
	if rec := do(t, api, "/api/logs?level=bogus"); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad level status = %d", rec.Code)
	}
	if rec := do(t, api, "/api/logs?limit=abc"); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad limit status = %d", rec.Code)
	}
}

func TestHealthEndpoint(t *testing.T) {
	api := newAPI(t, testRun("r1", state.Succeeded))
	rec := do(t, api, "/api/health")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	var body healthResponse
	decode(t, rec, &body)
	if body.Status != "ok" || body.Runs != 1 {
		t.Fatalf("health = %+v", body)
	}
	if !body.Time.Equal(clock.Epoch) {
		t.Fatalf("health used a clock other than the injected one: %s", body.Time)
	}
}

func TestStaticHandlerIsMounted(t *testing.T) {
	static := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("index"))
	})
	api, err := New(Config{Store: store.MustNewMemory(4), Static: static})
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	rec := do(t, api, "/")
	if rec.Code != http.StatusOK || rec.Body.String() != "index" {
		t.Fatalf("static handler = %d %q", rec.Code, rec.Body.String())
	}
}

func TestMethodNotAllowed(t *testing.T) {
	api := newAPI(t)
	rec := httptest.NewRecorder()
	api.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/runs", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST status = %d, want 405", rec.Code)
	}
}

func TestBuildPage(t *testing.T) {
	c, err := cursor.New(0, 2)
	if err != nil {
		t.Fatalf("cursor.New error: %v", err)
	}
	p := buildPage(c, 2, 5)
	if p.NextCursor == "" || p.Total != 5 || p.Returned != 2 {
		t.Fatalf("page = %+v", p)
	}
	if last := buildPage(c, 2, 2); last.NextCursor != "" {
		t.Fatalf("last page = %+v", last)
	}
}
