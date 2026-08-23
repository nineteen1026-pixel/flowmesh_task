package main

import (
	"bytes"
	"strings"
	"testing"

	"flowmesh/internal/logbuf"
)

func TestRunOnceSucceeds(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"-once"}, &stdout, &stderr)
	if code != exitOK {
		t.Fatalf("exit code = %d, stderr: %s", code, stderr.String())
	}
	out := stdout.String()
	for _, want := range []string{
		"flowmesh: loaded daily-ingest",
		"flowmesh: plan has",
		"state=succeeded",
		"batch 0:",
		"metrics:",
		"runs_succeeded",
		"log tail",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output is missing %q:\n%s", want, out)
		}
	}
	if stderr.Len() != 0 {
		t.Errorf("stderr = %s", stderr.String())
	}
}

func TestRunOnceInIncrementalMode(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-once", "-mode", "incremental"}, &stdout, &stderr); code != exitOK {
		t.Fatalf("exit code = %d, stderr: %s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "archive-raw") {
		t.Fatalf("output does not mention the conditional task:\n%s", stdout.String())
	}
	if !strings.Contains(stdout.String(), "state=succeeded") {
		t.Fatalf("incremental mode did not succeed:\n%s", stdout.String())
	}
}

func TestRunRespectsParallelOverride(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-once", "-parallel", "1"}, &stdout, &stderr); code != exitOK {
		t.Fatalf("exit code = %d, stderr: %s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "state=succeeded") {
		t.Fatalf("serial execution failed:\n%s", stdout.String())
	}
}

func TestRunSuppressesLogTail(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-once", "-log-tail", "0"}, &stdout, &stderr); code != exitOK {
		t.Fatalf("exit code = %d", code)
	}
	if strings.Contains(stdout.String(), "log tail") {
		t.Fatalf("the log tail was printed even though it was disabled")
	}
}

func TestRunRejectsUnknownFlag(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-nope"}, &stdout, &stderr); code != exitFailure {
		t.Fatalf("exit code = %d, want %d", code, exitFailure)
	}
	if stderr.Len() == 0 {
		t.Fatalf("the flag error was not reported")
	}
}

func TestLevelLabel(t *testing.T) {
	if got := levelLabel(""); got != string(logbuf.LevelInfo) {
		t.Fatalf("levelLabel(\"\") = %q", got)
	}
	if got := levelLabel(logbuf.LevelError); got != "error" {
		t.Fatalf("levelLabel(error) = %q", got)
	}
}
