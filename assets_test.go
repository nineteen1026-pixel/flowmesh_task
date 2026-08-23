package flowmesh

import (
	"io/fs"
	"strings"
	"testing"
)

func TestWebFSHoldsTheOperatorView(t *testing.T) {
	entries, err := fs.ReadDir(WebFS, WebRoot)
	if err != nil {
		t.Fatalf("ReadDir(%s) error: %v", WebRoot, err)
	}
	found := make(map[string]bool, len(entries))
	for _, entry := range entries {
		found[entry.Name()] = true
	}
	for _, name := range []string{"index.html", "app.js", "style.css"} {
		if !found[name] {
			t.Errorf("web/%s is not embedded", name)
		}
	}
}

func TestEmbeddedIndexIsNotEmpty(t *testing.T) {
	data, err := fs.ReadFile(WebFS, WebRoot+"/index.html")
	if err != nil {
		t.Fatalf("ReadFile error: %v", err)
	}
	if !strings.Contains(string(data), "flowmesh") {
		t.Fatalf("the embedded index does not mention flowmesh")
	}
}
