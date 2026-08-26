package state

import (
	"errors"
	"testing"
)

func TestAllStatesAreValid(t *testing.T) {
	all := All()
	if len(all) != 7 {
		t.Fatalf("All() returned %d states, want 7", len(all))
	}
	for _, s := range all {
		if !Valid(s) {
			t.Errorf("Valid(%s) = false", s)
		}
	}
	if Valid(State("bogus")) {
		t.Errorf("Valid(bogus) = true")
	}
}

func TestParse(t *testing.T) {
	got, err := Parse("running")
	if err != nil {
		t.Fatalf("Parse(running) error: %v", err)
	}
	if got != Running {
		t.Fatalf("Parse(running) = %s", got)
	}
	if _, err := Parse("nope"); err == nil {
		t.Fatalf("Parse(nope) did not fail")
	} else {
		var unknown *UnknownStateError
		if !errors.As(err, &unknown) || unknown.Value != "nope" {
			t.Fatalf("Parse(nope) error = %v, want UnknownStateError", err)
		}
	}
}

func TestAdvanceLegal(t *testing.T) {
	steps := []struct {
		from State
		to   State
	}{
		{Pending, Ready},
		{Ready, Running},
		{Running, Succeeded},
		{Running, Failed},
		{Running, Ready},
		{Pending, Skipped},
		{Ready, Cancelled},
	}
	for _, step := range steps {
		got, err := Advance(step.from, step.to)
		if err != nil {
			t.Errorf("Advance(%s, %s) error: %v", step.from, step.to, err)
			continue
		}
		if got != step.to {
			t.Errorf("Advance(%s, %s) = %s", step.from, step.to, got)
		}
	}
}

func TestAdvanceIllegal(t *testing.T) {
	if _, err := Advance(Succeeded, Running); err == nil {
		t.Fatalf("terminal state accepted a transition")
	} else {
		var te *TransitionError
		if !errors.As(err, &te) {
			t.Fatalf("error = %v, want TransitionError", err)
		}
	}
	if _, err := Advance(Pending, Running); err == nil {
		t.Fatalf("pending -> running should not be legal")
	}
	if _, err := Advance(State("x"), Ready); err == nil {
		t.Fatalf("unknown source state accepted")
	}
	if _, err := Advance(Pending, State("x")); err == nil {
		t.Fatalf("unknown target state accepted")
	}
}

func TestTerminalAndActive(t *testing.T) {
	for _, s := range []State{Succeeded, Failed, Skipped, Cancelled} {
		if !Terminal(s) {
			t.Errorf("Terminal(%s) = false", s)
		}
		if Active(s) {
			t.Errorf("Active(%s) = true", s)
		}
	}
	for _, s := range []State{Pending, Ready, Running} {
		if Terminal(s) {
			t.Errorf("Terminal(%s) = true", s)
		}
		if !Active(s) {
			t.Errorf("Active(%s) = false", s)
		}
	}
	if !Successful(Skipped) || !Successful(Succeeded) || Successful(Failed) {
		t.Errorf("Successful classification is wrong")
	}
}

func TestNextIsSorted(t *testing.T) {
	next := Next(Running)
	if len(next) != 4 {
		t.Fatalf("Next(running) = %v", next)
	}
	if next[0] != Ready {
		t.Fatalf("Next(running)[0] = %s, want ready", next[0])
	}
	if Next(State("bogus")) != nil {
		t.Fatalf("Next(bogus) should be nil")
	}
}

func TestAggregate(t *testing.T) {
	cases := []struct {
		name  string
		input []State
		want  State
	}{
		{"empty", nil, Succeeded},
		{"all done", []State{Succeeded, Skipped}, Succeeded},
		{"one running", []State{Succeeded, Running, Failed}, Running},
		{"one failed", []State{Succeeded, Failed, Skipped}, Failed},
		{"cancelled", []State{Succeeded, Cancelled}, Cancelled},
		{"pending", []State{Succeeded, Pending}, Pending},
		{"failure beats cancel", []State{Failed, Cancelled}, Failed},
	}
	for _, tc := range cases {
		if got := Aggregate(tc.input); got != tc.want {
			t.Errorf("%s: Aggregate() = %s, want %s", tc.name, got, tc.want)
		}
	}
}

func TestCanAdvance(t *testing.T) {
	if !CanAdvance(Pending, Cancelled) {
		t.Errorf("pending -> cancelled should be allowed")
	}
	if CanAdvance(Skipped, Running) {
		t.Errorf("skipped -> running should not be allowed")
	}
	if CanAdvance(State("bogus"), Ready) {
		t.Errorf("unknown state should not advance")
	}
}
