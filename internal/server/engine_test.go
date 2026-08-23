package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"flowmesh/internal/clock"
	"flowmesh/internal/model"
	"flowmesh/internal/registry"
	"flowmesh/internal/sample"
	"flowmesh/internal/state"
)

func newEngine(t *testing.T) *Engine {
	t.Helper()
	engine, err := NewEngine(Options{
		Workflow: sample.Workflow(),
		Registry: sample.Registry(clock.System()),
		Clock:    clock.System(),
	})
	if err != nil {
		t.Fatalf("NewEngine error: %v", err)
	}
	return engine
}

func TestNewEngineValidation(t *testing.T) {
	if _, err := NewEngine(Options{}); !errors.Is(err, ErrNoWorkflow) {
		t.Fatalf("NewEngine without a workflow error = %v", err)
	}
	if _, err := NewEngine(Options{Workflow: sample.Workflow()}); !errors.Is(err, ErrNoRegistry) {
		t.Fatalf("NewEngine without a registry error = %v", err)
	}
	broken := &model.Workflow{Name: "broken"}
	if _, err := NewEngine(Options{Workflow: broken, Registry: registry.New()}); err == nil {
		t.Fatalf("NewEngine accepted an invalid workflow")
	}
}

func TestEngineAccessors(t *testing.T) {
	engine := newEngine(t)
	if engine.Workflow().Name != sample.WorkflowName {
		t.Fatalf("Workflow() = %q", engine.Workflow().Name)
	}
	if engine.Graph().Len() != engine.Workflow().TaskCount() {
		t.Fatalf("graph has %d nodes for %d tasks", engine.Graph().Len(), engine.Workflow().TaskCount())
	}
	if engine.Plan().BatchCount() < 2 {
		t.Fatalf("plan = %d batches", engine.Plan().BatchCount())
	}
	if engine.Store() == nil || engine.Metrics() == nil || engine.Logs() == nil || engine.Bus() == nil {
		t.Fatalf("an engine dependency is nil")
	}
}

func TestRunOnceStoresTheRun(t *testing.T) {
	engine := newEngine(t)
	run, err := engine.RunOnce(context.Background(), sample.Vars())
	if err != nil {
		t.Fatalf("RunOnce error: %v", err)
	}
	if run.State != state.Succeeded {
		t.Fatalf("run state = %s (%s)", run.State, run.Error)
	}
	if engine.Store().Len() != 1 {
		t.Fatalf("store holds %d runs", engine.Store().Len())
	}
	stored, err := engine.Store().Get(run.ID)
	if err != nil {
		t.Fatalf("Get error: %v", err)
	}
	if stored.State != run.State {
		t.Fatalf("stored state = %s", stored.State)
	}
	counts := run.Counts()
	if counts.Skipped == 0 {
		t.Fatalf("the conditional branch did not skip: %+v", counts)
	}
	if counts.Failed != 0 {
		t.Fatalf("the demonstration run failed a task: %+v", counts)
	}
}

func TestRunOnceIsRepeatable(t *testing.T) {
	engine := newEngine(t)
	first, err := engine.RunOnce(context.Background(), sample.Vars())
	if err != nil {
		t.Fatalf("first RunOnce error: %v", err)
	}
	second, err := engine.RunOnce(context.Background(), sample.Vars())
	if err != nil {
		t.Fatalf("second RunOnce error: %v", err)
	}
	if first.ID == second.ID {
		t.Fatalf("both runs share the id %q", first.ID)
	}
	if first.Counts() != second.Counts() {
		t.Fatalf("counts differ between runs: %+v vs %+v", first.Counts(), second.Counts())
	}
	if engine.Store().Len() != 2 {
		t.Fatalf("store holds %d runs", engine.Store().Len())
	}
}

func TestIncrementalModeChangesTheSkippedBranch(t *testing.T) {
	engine := newEngine(t)
	vars := sample.Vars()
	vars["mode"] = "incremental"
	run, err := engine.RunOnce(context.Background(), vars)
	if err != nil {
		t.Fatalf("RunOnce error: %v", err)
	}
	archive, ok := run.TaskRun("archive-raw")
	if !ok {
		t.Fatalf("archive-raw is missing from the run")
	}
	if archive.State != state.Succeeded {
		t.Fatalf("archive-raw = %s, want succeeded in incremental mode", archive.State)
	}
	cache, _ := run.TaskRun("refresh-cache")
	if cache.State != state.Skipped {
		t.Fatalf("refresh-cache = %s, want skipped in incremental mode", cache.State)
	}
}

func TestReport(t *testing.T) {
	engine := newEngine(t)
	run, err := engine.RunOnce(context.Background(), sample.Vars())
	if err != nil {
		t.Fatalf("RunOnce error: %v", err)
	}
	report := engine.Report(run)
	for _, want := range []string{run.ID, "batch 0", "succeeded", "tasks:"} {
		if !strings.Contains(report, want) {
			t.Errorf("report is missing %q:\n%s", want, report)
		}
	}
	if Report := engine.Report(nil); Report != "<no run>" {
		t.Fatalf("Report(nil) = %q", Report)
	}
}

func TestHandlerServesApiAndFrontEnd(t *testing.T) {
	engine := newEngine(t)
	if _, err := engine.RunOnce(context.Background(), sample.Vars()); err != nil {
		t.Fatalf("RunOnce error: %v", err)
	}
	handler := engine.Handler()

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/runs", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/runs status = %d", rec.Code)
	}
	var runs struct {
		Runs []struct {
			ID string `json:"id"`
		} `json:"runs"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &runs); err != nil {
		t.Fatalf("decode error: %v", err)
	}
	if len(runs.Runs) != 1 {
		t.Fatalf("/api/runs returned %d runs", len(runs.Runs))
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "flowmesh") {
		t.Fatalf("/ status = %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/graph", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/graph status = %d", rec.Code)
	}
}

func TestServeShutsDownWithTheContext(t *testing.T) {
	engine := newEngine(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- engine.Serve(ctx, "127.0.0.1:0")
	}()

	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("Serve did not return after the context was cancelled")
	}
}

func TestServeReportsListenErrors(t *testing.T) {
	engine := newEngine(t)
	err := engine.Serve(context.Background(), "127.0.0.1:99999")
	if err == nil {
		t.Fatalf("Serve accepted an invalid address")
	}
}
