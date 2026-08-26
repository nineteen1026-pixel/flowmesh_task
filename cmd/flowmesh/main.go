// Command flowmesh loads the built-in demonstration workflow, executes
// it once and then serves the read only operator view over HTTP.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"flowmesh/internal/clock"
	"flowmesh/internal/logbuf"
	"flowmesh/internal/sample"
	"flowmesh/internal/server"
	"flowmesh/internal/state"
)

// exit codes returned by the command.
const (
	exitOK      = 0
	exitFailure = 1
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("flowmesh", flag.ContinueOnError)
	fs.SetOutput(stderr)
	once := fs.Bool("once", false, "run the workflow once and exit without serving HTTP")
	addr := fs.String("addr", server.DefaultAddr, "address the operator view listens on")
	mode := fs.String("mode", "full", "ingest mode passed to the workflow conditions")
	parallel := fs.Int("parallel", 0, "override the workflow concurrency limit")
	logTail := fs.Int("log-tail", 12, "number of log lines printed after the run")
	if err := fs.Parse(args); err != nil {
		return exitFailure
	}

	sysClock := clock.System()
	workflow := sample.Workflow()
	engine, err := server.NewEngine(server.Options{
		Workflow:    workflow,
		Registry:    sample.Registry(sysClock),
		Clock:       sysClock,
		MaxParallel: *parallel,
	})
	if err != nil {
		fmt.Fprintf(stderr, "flowmesh: cannot start engine: %v\n", err)
		return exitFailure
	}

	fmt.Fprintf(stdout, "flowmesh: loaded %s\n", sample.Describe(workflow))
	stats := engine.Plan().Stats()
	fmt.Fprintf(stdout, "flowmesh: plan has %d batches, width %d, critical path %d\n",
		stats.Batches, stats.Width, stats.CriticalPath)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	vars := sample.Vars()
	vars["mode"] = *mode
	runRecord, err := engine.RunOnce(ctx, vars)
	if err != nil {
		fmt.Fprintf(stderr, "flowmesh: run failed to start: %v\n", err)
		return exitFailure
	}
	fmt.Fprint(stdout, engine.Report(runRecord))
	printMetrics(stdout, engine)
	printLogTail(stdout, engine, *logTail)

	if *once {
		if runRecord.State != state.Succeeded {
			fmt.Fprintf(stderr, "flowmesh: run ended in state %s\n", runRecord.State)
			return exitFailure
		}
		return exitOK
	}

	fmt.Fprintf(stdout, "flowmesh: serving operator view on http://%s/\n", *addr)
	if err := engine.Serve(ctx, *addr); err != nil {
		fmt.Fprintf(stderr, "flowmesh: server error: %v\n", err)
		return exitFailure
	}
	fmt.Fprintln(stdout, "flowmesh: shutdown complete")
	return exitOK
}

func printMetrics(stdout io.Writer, engine *server.Engine) {
	snapshot := engine.Metrics().Snapshot()
	fmt.Fprintln(stdout, "metrics:")
	for _, counter := range snapshot.Counters {
		fmt.Fprintf(stdout, "  %-20s %d\n", counter.Name, counter.Value)
	}
	for _, histogram := range snapshot.Histograms {
		if histogram.Count == 0 {
			continue
		}
		fmt.Fprintf(stdout, "  %-20s count=%d mean=%.2f max=%.2f\n",
			histogram.Name, histogram.Count, histogram.Mean, histogram.Max)
	}
}

func printLogTail(stdout io.Writer, engine *server.Engine, n int) {
	if n <= 0 {
		return
	}
	entries := engine.Logs().Tail(n)
	if len(entries) == 0 {
		return
	}
	fmt.Fprintf(stdout, "log tail (%d of %d):\n", len(entries), engine.Logs().Len())
	for _, entry := range entries {
		task := entry.TaskID
		if task == "" {
			task = "-"
		}
		fmt.Fprintf(stdout, "  %-5s %-18s %s\n", levelLabel(entry.Level), task, entry.Message)
	}
}

func levelLabel(level logbuf.Level) string {
	if level == "" {
		return string(logbuf.LevelInfo)
	}
	return string(level)
}
