package webui

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestFSContainsTheFrontEnd(t *testing.T) {
	files, err := Files()
	if err != nil {
		t.Fatalf("Files error: %v", err)
	}
	want := map[string]bool{"index.html": false, "app.js": false, "style.css": false}
	for _, name := range files {
		if _, ok := want[name]; ok {
			want[name] = true
		}
	}
	for name, found := range want {
		if !found {
			t.Errorf("embedded tree is missing %s (got %v)", name, files)
		}
	}
}

func TestRead(t *testing.T) {
	data, err := Read("index.html")
	if err != nil {
		t.Fatalf("Read error: %v", err)
	}
	if !strings.Contains(string(data), "<html") {
		t.Fatalf("index.html does not look like HTML")
	}
	if _, err := Read("missing.txt"); err != ErrNotFound {
		t.Fatalf("Read(missing) error = %v", err)
	}
	if !Exists("style.css") || Exists("nope.css") {
		t.Fatalf("Exists is wrong")
	}
}

func TestContentType(t *testing.T) {
	cases := map[string]string{
		"index.html": "text/html; charset=utf-8",
		"app.js":     "text/javascript; charset=utf-8",
		"style.css":  "text/css; charset=utf-8",
		"data.json":  "application/json; charset=utf-8",
		"logo.svg":   "image/svg+xml",
		"notes.txt":  "text/plain; charset=utf-8",
		"blob.bin":   "application/octet-stream",
	}
	for name, want := range cases {
		if got := ContentType(name); got != want {
			t.Errorf("ContentType(%s) = %q, want %q", name, got, want)
		}
	}
}

func TestHandlerServesIndex(t *testing.T) {
	handler := MustHandler()
	for _, target := range []string{"/", "/index.html"} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d", target, rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); ct != "text/html; charset=utf-8" {
			t.Fatalf("GET %s content type = %q", target, ct)
		}
		if !strings.Contains(rec.Body.String(), "flowmesh") {
			t.Fatalf("GET %s did not serve the operator view", target)
		}
		if rec.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("GET %s is missing the nosniff header", target)
		}
	}
}

func TestHandlerServesAssets(t *testing.T) {
	handler := MustHandler()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/app.js", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "fetch") {
		t.Fatalf("app.js does not look like the polling script")
	}
	if ct := rec.Header().Get("Content-Type"); ct != "text/javascript; charset=utf-8" {
		t.Fatalf("content type = %q", ct)
	}
}

func TestHandlerMissingAsset(t *testing.T) {
	rec := httptest.NewRecorder()
	MustHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/nope.js", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestHandlerRejectsWrites(t *testing.T) {
	rec := httptest.NewRecorder()
	MustHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d", rec.Code)
	}
	if rec.Header().Get("Allow") == "" {
		t.Fatalf("the Allow header is missing")
	}
}

func TestHandlerHead(t *testing.T) {
	rec := httptest.NewRecorder()
	MustHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodHead, "/style.css", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("HEAD returned a body of %d bytes", rec.Body.Len())
	}
}

func TestNormalizeStaysInsideTheTree(t *testing.T) {
	cases := map[string]string{
		"":                "index.html",
		"/":               "index.html",
		"/index.html":     "index.html",
		"/app.js":         "app.js",
		"/../../etc/x":    "etc/x",
		"//style.css":     "style.css",
		"/sub/":           "sub/index.html",
		"/./app.js":       "app.js",
		"/a/../style.css": "style.css",
	}
	for input, want := range cases {
		if got := normalize(input); got != want {
			t.Errorf("normalize(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestMustFS(t *testing.T) {
	if MustFS() == nil {
		t.Fatalf("MustFS returned nil")
	}
}
