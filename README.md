# flowmesh

A workflow orchestration engine written in pure Go with no dependency outside
the standard library. flowmesh takes a workflow definition, turns it into a
directed acyclic graph, plans that graph into batches that may run
concurrently, executes the batches while honouring conditions, retry policies
and concurrency budgets, and exposes the resulting run state through a read
only HTTP API plus an embedded operator view.

## What it does

* **Graph** — nodes, edges, DFS cycle detection, Kahn topological sort,
  ancestor/descendant queries (`internal/dag`).
* **Planning** — dependency levels turned into concurrency batches, critical
  path, plan width and shape statistics (`internal/plan`).
* **State machine** — `pending → ready → running → succeeded | failed |
  skipped | cancelled` with an explicit transition table; illegal transitions
  return an error (`internal/state`).
* **Scheduling** — batch by batch execution, bounded fan-out, dependency
  gating, condition evaluation, retry with exponential backoff and jitter,
  per attempt timeouts, cancellation propagation (`internal/schedule`).
* **Conditions** — a tiny expression language (`==`, `!=`, `&&`, `||`, `!`,
  parentheses, identifiers and string literals) with a hand written lexer and
  recursive descent parser (`internal/expr`).
* **Observability** — an in-process event bus with bounded buffers and drop
  counting, a ring log buffer, counters and histograms
  (`internal/event`, `internal/logbuf`, `internal/metrics`).
* **Persistence** — bounded in-memory run storage and versioned JSON snapshot
  encoding with backward compatible decoding (`internal/store`,
  `internal/codec`).
* **HTTP** — `GET /api/runs`, `/api/runs/{id}`, `/api/graph`, `/api/metrics`,
  `/api/logs`, `/api/health`, all JSON, with opaque checksummed pagination
  cursors (`internal/httpapi`, `internal/cursor`).

## Layout

```
assets.go                 go:embed of web/ into the module root
cmd/flowmesh/main.go      executable entry point
web/                      read only operator view (plain HTML, CSS, JS)
internal/clock            injectable time source plus a deterministic fake
internal/codec            versioned JSON snapshot encoding
internal/cursor           opaque pagination cursors
internal/dag              graph, cycle detection, topological sort
internal/event            broadcast bus with bounded buffers
internal/expr             condition language: lexer, parser, evaluator
internal/hook             ordered lifecycle hooks with error aggregation
internal/httpapi          read only JSON API
internal/idgen            prefixed, monotonic, hashed identifiers
internal/limits           global and per type concurrency budgets
internal/logbuf           ring buffer of log entries
internal/metrics          counters and histograms
internal/model            workflow and run data types
internal/plan             batches, critical path, plan statistics
internal/registry         task type to handler mapping
internal/retry            retry policy, backoff, jitter
internal/sample           built-in demonstration workflow and handlers
internal/schedule         the scheduler itself
internal/server           component wiring and HTTP serving
internal/state            lifecycle state machine
internal/store            bounded in-memory run store
internal/validate         workflow definition validation
internal/webui            serves the embedded front-end
```

## Running

```
go run ./cmd/flowmesh -once     # run the demo workflow once and exit
go run ./cmd/flowmesh           # run it, then serve http://127.0.0.1:8080/
```

Flags:

| flag | default | meaning |
| --- | --- | --- |
| `-once` | `false` | run the workflow and exit without serving HTTP |
| `-addr` | `127.0.0.1:8080` | listen address of the operator view |
| `-mode` | `full` | value of the `mode` condition variable |
| `-parallel` | `0` | override the workflow concurrency limit |
| `-log-tail` | `12` | number of log lines printed after the run |

## Operator view

The page at `/` is deliberately read only: there is no form and no button that
mutates anything. It polls the API every two seconds and paints three panels —
a run overview, the execution plan laid out batch by batch with one coloured
card per task, and a table of the most recent log entries.

## Time

Nothing outside `internal/clock` calls the wall clock. Every component takes a
`clock.Clock`, which makes the scheduler, the retry backoff, the log ring and
the event bus fully deterministic under `clock.NewFake()`.

## Tests

```
go build ./...
go vet ./...
gofmt -l .
go test ./...
```
