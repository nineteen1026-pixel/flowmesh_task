package codec

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"flowmesh/internal/model"
	"flowmesh/internal/state"
)

func sampleRun() *model.Run {
	at := time.Unix(1700000000, 0).UTC()
	return &model.Run{
		ID:         "run-1",
		Workflow:   "ingest",
		Version:    "1.0.0",
		State:      state.Succeeded,
		CreatedAt:  at,
		StartedAt:  at,
		FinishedAt: at.Add(2 * time.Second),
		Vars:       map[string]string{"mode": "full"},
		Tasks: []model.TaskRun{
			{Name: "a", Type: "extract", State: state.Succeeded, Batch: 0, Attempts: 1},
			{Name: "b", Type: "load", State: state.Skipped, Batch: 1, SkipReason: "condition"},
		},
	}
}

func TestEncodeRejectsNil(t *testing.T) {
	if _, err := Encode(nil, time.Time{}); !errors.Is(err, ErrNilRun) {
		t.Fatalf("Encode(nil) error = %v", err)
	}
	if _, err := EncodeIndent(nil, time.Time{}, "  "); !errors.Is(err, ErrNilRun) {
		t.Fatalf("EncodeIndent(nil) error = %v", err)
	}
}

func TestRoundTrip(t *testing.T) {
	original := sampleRun()
	decoded, err := RoundTrip(original, time.Unix(1700000100, 0).UTC())
	if err != nil {
		t.Fatalf("RoundTrip error: %v", err)
	}
	if decoded.ID != original.ID || decoded.State != original.State {
		t.Fatalf("decoded header = %+v", decoded)
	}
	if len(decoded.Tasks) != 2 || decoded.Tasks[1].SkipReason != "condition" {
		t.Fatalf("decoded tasks = %+v", decoded.Tasks)
	}
	if decoded.Vars["mode"] != "full" {
		t.Fatalf("decoded vars = %v", decoded.Vars)
	}
	if !decoded.FinishedAt.Equal(original.FinishedAt) {
		t.Fatalf("timestamps did not survive: %s", decoded.FinishedAt)
	}
}

func TestEncodeCarriesVersion(t *testing.T) {
	raw, err := Encode(sampleRun(), time.Unix(1700000100, 0).UTC())
	if err != nil {
		t.Fatalf("Encode error: %v", err)
	}
	env, err := DecodeEnvelope(raw)
	if err != nil {
		t.Fatalf("DecodeEnvelope error: %v", err)
	}
	if env.Version != Version {
		t.Fatalf("Version = %d, want %d", env.Version, Version)
	}
	if env.EncodedAt.IsZero() {
		t.Fatalf("EncodedAt was not written")
	}
	if len(env.Run) == 0 {
		t.Fatalf("run payload is empty")
	}
}

func TestEncodeIndent(t *testing.T) {
	raw, err := EncodeIndent(sampleRun(), time.Time{}, "  ")
	if err != nil {
		t.Fatalf("EncodeIndent error: %v", err)
	}
	if !strings.Contains(string(raw), "\n  ") {
		t.Fatalf("EncodeIndent did not indent: %s", raw)
	}
	if _, err := Decode(raw); err != nil {
		t.Fatalf("indented payload does not decode: %v", err)
	}
}

func TestDecodeRejectsBadPayload(t *testing.T) {
	if _, err := Decode([]byte("not json")); err == nil {
		t.Fatalf("Decode accepted garbage")
	}
	var unsupported *UnsupportedVersionError
	if _, err := Decode([]byte(`{"version":99,"run":{}}`)); !errors.As(err, &unsupported) {
		t.Fatalf("Decode error = %v, want UnsupportedVersionError", err)
	}
	if _, err := Decode([]byte(`{"version":0,"run":{}}`)); err == nil {
		t.Fatalf("Decode accepted version 0")
	}
	if _, err := Decode([]byte(`{"version":2}`)); !errors.Is(err, ErrMissingRun) {
		t.Fatalf("Decode error = %v, want ErrMissingRun", err)
	}
	if _, err := DecodeEnvelope([]byte("not json")); err == nil {
		t.Fatalf("DecodeEnvelope accepted garbage")
	}
}

func TestSupported(t *testing.T) {
	if !Supported(MinVersion) || !Supported(Version) {
		t.Fatalf("supported range is wrong")
	}
	if Supported(MinVersion-1) || Supported(Version+1) {
		t.Fatalf("Supported accepted an out of range version")
	}
}

func TestDecodeLegacyPayload(t *testing.T) {
	legacy := `{
		"version": 1,
		"encoded_at": "2023-11-14T22:13:20Z",
		"data": {
			"id": "run-old",
			"workflow": "ingest",
			"version": "0.9.0",
			"status": "failed",
			"created_at": "2023-11-14T22:13:20Z",
			"tasks": [
				{"name": "a", "type": "extract", "status": "succeeded", "attempts": 1},
				{"name": "b", "type": "load", "status": "failed", "attempts": 2, "error": "boom"}
			]
		}
	}`
	run, err := Decode([]byte(legacy))
	if err != nil {
		t.Fatalf("Decode(legacy) error: %v", err)
	}
	if run.ID != "run-old" || run.State != state.Failed {
		t.Fatalf("legacy run = %+v", run)
	}
	if len(run.Tasks) != 2 {
		t.Fatalf("legacy tasks = %+v", run.Tasks)
	}
	if run.Tasks[0].State != state.Succeeded || run.Tasks[1].State != state.Failed {
		t.Fatalf("legacy task states = %s, %s", run.Tasks[0].State, run.Tasks[1].State)
	}
	if run.Tasks[1].Error != "boom" {
		t.Fatalf("legacy error field lost: %q", run.Tasks[1].Error)
	}
	if run.Vars == nil {
		t.Fatalf("normalize did not allocate the variable map")
	}
}

func TestLegacyUnknownStateFallsBackToPending(t *testing.T) {
	legacy := `{"version":1,"data":{"id":"r","status":"weird","tasks":[{"name":"a","status":"bogus"}]}}`
	run, err := Decode([]byte(legacy))
	if err != nil {
		t.Fatalf("Decode error: %v", err)
	}
	if run.State != state.Pending || run.Tasks[0].State != state.Pending {
		t.Fatalf("fallback states = %s, %s", run.State, run.Tasks[0].State)
	}
}

func TestCurrentVersionNormalisesBadState(t *testing.T) {
	body, err := json.Marshal(map[string]any{
		"id":    "r",
		"state": "weird",
		"tasks": []map[string]any{{"name": "a", "state": "bogus", "batch": -3}},
	})
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}
	payload, err := json.Marshal(Envelope{Version: Version, Run: body})
	if err != nil {
		t.Fatalf("marshal envelope error: %v", err)
	}
	run, err := Decode(payload)
	if err != nil {
		t.Fatalf("Decode error: %v", err)
	}
	if run.State != state.Pending || run.Tasks[0].State != state.Pending {
		t.Fatalf("normalize did not fix the states")
	}
	if run.Tasks[0].Batch != 0 {
		t.Fatalf("normalize did not clamp the batch index: %d", run.Tasks[0].Batch)
	}
}
