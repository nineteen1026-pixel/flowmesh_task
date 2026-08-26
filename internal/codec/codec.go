// Package codec encodes and decodes run snapshots as JSON. Every
// payload carries a format version so that older snapshots keep loading
// after the schema evolves.
package codec

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"flowmesh/internal/model"
	"flowmesh/internal/state"
)

// Version is the format version written by Encode.
const Version = 2

// MinVersion is the oldest format version Decode still understands.
const MinVersion = 1

// ErrNilRun is returned when encoding a nil run.
var ErrNilRun = errors.New("codec: run must not be nil")

// ErrMissingRun is returned when a payload carries no run body.
var ErrMissingRun = errors.New("codec: payload has no run")

// UnsupportedVersionError reports a payload version outside the
// supported range.
type UnsupportedVersionError struct {
	Version int
}

func (e *UnsupportedVersionError) Error() string {
	return fmt.Sprintf("codec: unsupported snapshot version %d (supported %d..%d)",
		e.Version, MinVersion, Version)
}

// Envelope is the wire representation of a snapshot.
type Envelope struct {
	Version   int             `json:"version"`
	EncodedAt time.Time       `json:"encoded_at"`
	Run       json.RawMessage `json:"run,omitempty"`
	// Data is the field name used by version 1 payloads.
	Data json.RawMessage `json:"data,omitempty"`
}

// body returns whichever field carries the run payload.
func (e Envelope) body() json.RawMessage {
	if len(e.Run) > 0 {
		return e.Run
	}
	return e.Data
}

// legacyRun mirrors the version 1 run layout, where the lifecycle field
// was named "status" and tasks carried no batch index.
type legacyRun struct {
	ID         string            `json:"id"`
	Workflow   string            `json:"workflow"`
	Version    string            `json:"version"`
	Status     string            `json:"status"`
	State      string            `json:"state"`
	CreatedAt  time.Time         `json:"created_at"`
	StartedAt  time.Time         `json:"started_at"`
	FinishedAt time.Time         `json:"finished_at"`
	Vars       map[string]string `json:"vars"`
	Error      string            `json:"error"`
	Tasks      []legacyTask      `json:"tasks"`
}

type legacyTask struct {
	Name       string    `json:"name"`
	Type       string    `json:"type"`
	Status     string    `json:"status"`
	State      string    `json:"state"`
	Batch      int       `json:"batch"`
	Attempts   int       `json:"attempts"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	Error      string    `json:"error"`
	SkipReason string    `json:"skip_reason"`
	Deps       []string  `json:"deps"`
}

// Encode serialises a run into a versioned snapshot payload.
func Encode(run *model.Run, encodedAt time.Time) ([]byte, error) {
	if run == nil {
		return nil, ErrNilRun
	}
	body, err := json.Marshal(run)
	if err != nil {
		return nil, fmt.Errorf("codec: marshal run: %w", err)
	}
	env := Envelope{Version: Version, EncodedAt: encodedAt, Run: body}
	out, err := json.Marshal(env)
	if err != nil {
		return nil, fmt.Errorf("codec: marshal envelope: %w", err)
	}
	return out, nil
}

// EncodeIndent is Encode with human readable formatting.
func EncodeIndent(run *model.Run, encodedAt time.Time, indent string) ([]byte, error) {
	raw, err := Encode(run, encodedAt)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	if err := json.Indent(&buf, raw, "", indent); err != nil {
		return nil, fmt.Errorf("codec: indent: %w", err)
	}
	return buf.Bytes(), nil
}

// EncodeAll serialises a batch of runs, keeping their order. It stops at the
// first run it cannot encode and reports which one failed.
func EncodeAll(runs []*model.Run, encodedAt time.Time) ([][]byte, error) {
	out := make([][]byte, 0, len(runs))
	for i, run := range runs {
		body, err := json.Marshal(run)
		if err != nil {
			return nil, fmt.Errorf("codec: marshal run %d: %w", i, err)
		}
		payload, err := json.Marshal(Envelope{Version: Version, EncodedAt: encodedAt, Run: body})
		if err != nil {
			return nil, fmt.Errorf("codec: marshal envelope %d: %w", i, err)
		}
		out = append(out, payload)
	}
	return out, nil
}

// Decode parses a snapshot payload of any supported version.
func Decode(data []byte) (*model.Run, error) {
	var env Envelope
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, fmt.Errorf("codec: unmarshal envelope: %w", err)
	}
	if env.Version < MinVersion || env.Version > Version {
		return nil, &UnsupportedVersionError{Version: env.Version}
	}
	body := env.body()
	if len(body) == 0 {
		return nil, ErrMissingRun
	}
	if env.Version == Version {
		var run model.Run
		if err := json.Unmarshal(body, &run); err != nil {
			return nil, fmt.Errorf("codec: unmarshal run: %w", err)
		}
		normalize(&run)
		return &run, nil
	}
	return decodeLegacy(body)
}

// DecodeEnvelope parses only the envelope header, which lets callers
// inspect the version before committing to a full decode.
func DecodeEnvelope(data []byte) (Envelope, error) {
	var env Envelope
	if err := json.Unmarshal(data, &env); err != nil {
		return Envelope{}, fmt.Errorf("codec: unmarshal envelope: %w", err)
	}
	return env, nil
}

// Supported reports whether a version can be decoded.
func Supported(version int) bool {
	return version >= MinVersion && version <= Version
}

// RoundTrip encodes and decodes a run, which is handy for tests and for
// verifying that a run survives persistence.
func RoundTrip(run *model.Run, encodedAt time.Time) (*model.Run, error) {
	raw, err := Encode(run, encodedAt)
	if err != nil {
		return nil, err
	}
	return Decode(raw)
}

func decodeLegacy(body []byte) (*model.Run, error) {
	var legacy legacyRun
	if err := json.Unmarshal(body, &legacy); err != nil {
		return nil, fmt.Errorf("codec: unmarshal legacy run: %w", err)
	}
	run := &model.Run{
		ID:         legacy.ID,
		Workflow:   legacy.Workflow,
		Version:    legacy.Version,
		State:      pickState(legacy.State, legacy.Status),
		CreatedAt:  legacy.CreatedAt,
		StartedAt:  legacy.StartedAt,
		FinishedAt: legacy.FinishedAt,
		Error:      legacy.Error,
	}
	if legacy.Vars != nil {
		run.Vars = make(map[string]string, len(legacy.Vars))
		for key, value := range legacy.Vars {
			run.Vars[key] = value
		}
	}
	for _, task := range legacy.Tasks {
		run.Tasks = append(run.Tasks, model.TaskRun{
			Name:       task.Name,
			Type:       task.Type,
			State:      pickState(task.State, task.Status),
			Batch:      task.Batch,
			Attempts:   task.Attempts,
			StartedAt:  task.StartedAt,
			FinishedAt: task.FinishedAt,
			Error:      task.Error,
			SkipReason: task.SkipReason,
			Deps:       append([]string(nil), task.Deps...),
		})
	}
	normalize(run)
	return run, nil
}

// pickState resolves the lifecycle value from the current field falling
// back to the legacy one, defaulting to pending when both are unusable.
func pickState(current, legacy string) state.State {
	for _, candidate := range []string{current, legacy} {
		if candidate == "" {
			continue
		}
		if parsed, err := state.Parse(candidate); err == nil {
			return parsed
		}
	}
	return state.Pending
}

// normalize fills in defaults that older payloads may omit.
func normalize(run *model.Run) {
	if run == nil {
		return
	}
	if !state.Valid(run.State) {
		run.State = state.Pending
	}
	if run.Vars == nil {
		run.Vars = make(map[string]string)
	}
	for i := range run.Tasks {
		if !state.Valid(run.Tasks[i].State) {
			run.Tasks[i].State = state.Pending
		}
		if run.Tasks[i].Batch < 0 {
			run.Tasks[i].Batch = 0
		}
	}
}
