package expr

import (
	"errors"
	"reflect"
	"testing"
)

func env() MapEnv {
	return MapEnv{
		"mode":    "full",
		"tenant":  "acme",
		"dry-run": "false",
		"flag":    "true",
		"blank":   "",
	}
}

func TestEvalBlankIsTrue(t *testing.T) {
	for _, src := range []string{"", "   ", "\t\n"} {
		got, err := Eval(src, env())
		if err != nil {
			t.Fatalf("Eval(%q) error: %v", src, err)
		}
		if !got {
			t.Fatalf("Eval(%q) = false, want true", src)
		}
	}
}

func TestEvalCases(t *testing.T) {
	cases := []struct {
		src  string
		want bool
	}{
		{`mode == "full"`, true},
		{`mode == "incremental"`, false},
		{`mode != "incremental"`, true},
		{`flag`, true},
		{`blank`, false},
		{`!blank`, true},
		{`!flag`, false},
		{`mode == "full" && tenant == "acme"`, true},
		{`mode == "full" && tenant == "other"`, false},
		{`mode == "nope" || tenant == "acme"`, true},
		{`mode == "nope" || tenant == "nope"`, false},
		{`(mode == "full" || flag) && dry-run != "true"`, true},
		{`true`, true},
		{`false`, false},
		{`true && !false`, true},
		{`"a" == "a"`, true},
		{`'a' != "b"`, true},
		{`!(mode == "full")`, false},
	}
	for _, tc := range cases {
		got, err := Eval(tc.src, env())
		if err != nil {
			t.Errorf("Eval(%q) error: %v", tc.src, err)
			continue
		}
		if got != tc.want {
			t.Errorf("Eval(%q) = %v, want %v", tc.src, got, tc.want)
		}
	}
}

func TestEvalUnknownVariable(t *testing.T) {
	_, err := Eval(`missing == "x"`, env())
	var unknown *UnknownVariableError
	if !errors.As(err, &unknown) {
		t.Fatalf("error = %v, want UnknownVariableError", err)
	}
	if unknown.Name != "missing" {
		t.Fatalf("unknown variable = %q", unknown.Name)
	}
	if _, err := Eval("mode", nil); err == nil {
		t.Fatalf("nil env should not resolve variables")
	}
}

func TestShortCircuit(t *testing.T) {
	if got, err := Eval(`blank && missing`, env()); err != nil || got {
		t.Fatalf("&& did not short circuit: %v %v", got, err)
	}
	if got, err := Eval(`flag || missing`, env()); err != nil || !got {
		t.Fatalf("|| did not short circuit: %v %v", got, err)
	}
}

func TestSyntaxErrors(t *testing.T) {
	bad := []string{
		`mode ==`,
		`== "full"`,
		`(mode == "full"`,
		`mode = "full"`,
		`mode & flag`,
		`mode | flag`,
		`"unterminated`,
		`mode == "full" extra`,
		`mode == $`,
	}
	for _, src := range bad {
		if err := Check(src); err == nil {
			t.Errorf("Check(%q) accepted invalid input", src)
		}
	}
	var syntax *SyntaxError
	if err := Check(`mode = "full"`); !errors.As(err, &syntax) {
		t.Fatalf("error = %v, want SyntaxError", err)
	}
}

func TestVariables(t *testing.T) {
	vars, err := Variables(`mode == "full" && (tenant != "x" || !flag)`)
	if err != nil {
		t.Fatalf("Variables error: %v", err)
	}
	want := []string{"flag", "mode", "tenant"}
	if !reflect.DeepEqual(vars, want) {
		t.Fatalf("Variables() = %v, want %v", vars, want)
	}
	if vars, err := Variables("  "); err != nil || vars != nil {
		t.Fatalf("Variables(blank) = %v, %v", vars, err)
	}
	if _, err := Variables("("); err == nil {
		t.Fatalf("Variables accepted invalid input")
	}
}

func TestIsEngineInjected(t *testing.T) {
	cases := []struct {
		name string
		want bool
	}{
		{"state.a", true},
		{"state", false}, // no namespace qualifier
		{"run.id", true},
		{"run.workflow", true},
		{"output.b", true},
		{"mode", false},
		{"dry-run", false}, // dash is not a namespace boundary
		{"", false},
		{"x.y", false}, // unknown namespace
	}
	for _, tc := range cases {
		if got := IsEngineInjected(tc.name); got != tc.want {
			t.Errorf("IsEngineInjected(%q) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestExternalVariables(t *testing.T) {
	vars, err := ExternalVariables(`mode == "full" && dry-run != "true" && state.a == "succeeded" && run.id != "" && output.b != ""`)
	if err != nil {
		t.Fatalf("ExternalVariables error: %v", err)
	}
	want := []string{"dry-run", "mode"}
	if !reflect.DeepEqual(vars, want) {
		t.Fatalf("ExternalVariables() = %v, want %v", vars, want)
	}
	// A blank expression yields nil, matching Variables.
	if vars, err := ExternalVariables("   "); err != nil || vars != nil {
		t.Fatalf("ExternalVariables(blank) = %v, %v", vars, err)
	}
	// A condition that only reads engine-injected variables yields nil,
	// since the caller has nothing to supply.
	if vars, err := ExternalVariables(`state.a == "succeeded" || run.id != ""`); err != nil || vars != nil {
		t.Fatalf("ExternalVariables(engine-only) = %v, %v, want nil", vars, err)
	}
	// Syntax errors propagate.
	if _, err := ExternalVariables("("); err == nil {
		t.Fatalf("ExternalVariables accepted invalid input")
	}
}

func TestParseRendersCanonicalForm(t *testing.T) {
	node, err := Parse(`mode == "full" && !flag`)
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	want := `((mode == "full") && !flag)`
	if node.String() != want {
		t.Fatalf("String() = %q, want %q", node.String(), want)
	}
	literal, err := Parse("true")
	if err != nil {
		t.Fatalf("Parse(true) error: %v", err)
	}
	if literal.String() != "true" {
		t.Fatalf("String() = %q", literal.String())
	}
}

func TestEscapesInStrings(t *testing.T) {
	got, err := Eval(`tenant == "acme"`, MapEnv{"tenant": "acme"})
	if err != nil || !got {
		t.Fatalf("plain string compare failed: %v %v", got, err)
	}
	got, err = Eval(`v == "a\"b"`, MapEnv{"v": `a"b`})
	if err != nil || !got {
		t.Fatalf("escaped quote compare failed: %v %v", got, err)
	}
}

func TestMapEnvKeys(t *testing.T) {
	keys := MapEnv{"b": "", "a": "", "c": ""}.Keys()
	if !reflect.DeepEqual(keys, []string{"a", "b", "c"}) {
		t.Fatalf("Keys() = %v", keys)
	}
	if _, ok := env().Lookup("nope"); ok {
		t.Fatalf("Lookup found a missing key")
	}
}

func TestEvalNode(t *testing.T) {
	node, err := Parse("flag")
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	got, err := EvalNode(node, env())
	if err != nil || !got {
		t.Fatalf("EvalNode() = %v, %v", got, err)
	}
}
