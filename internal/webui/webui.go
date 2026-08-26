// Package webui serves the embedded read only operator front-end.
package webui

import (
	"errors"
	"io/fs"
	"net/http"
	"path"
	"sort"
	"strings"

	root "flowmesh"
)

// ErrNotFound is returned when an asset does not exist in the embedded
// tree.
var ErrNotFound = errors.New("webui: asset not found")

// IndexFile is the document served for directory requests.
const IndexFile = "index.html"

// contentTypes maps file extensions to the content type header served
// for them. Anything unknown falls back to octet-stream.
var contentTypes = map[string]string{
	".html": "text/html; charset=utf-8",
	".css":  "text/css; charset=utf-8",
	".js":   "text/javascript; charset=utf-8",
	".json": "application/json; charset=utf-8",
	".svg":  "image/svg+xml",
	".txt":  "text/plain; charset=utf-8",
}

// FS returns the embedded asset tree rooted at the web directory.
func FS() (fs.FS, error) {
	return fs.Sub(root.WebFS, root.WebRoot)
}

// MustFS is FS but panics when the embedded tree is unusable, which can
// only happen if the build was tampered with.
func MustFS() fs.FS {
	sub, err := FS()
	if err != nil {
		panic(err)
	}
	return sub
}

// Files lists the embedded asset paths in sorted order.
func Files() ([]string, error) {
	sub, err := FS()
	if err != nil {
		return nil, err
	}
	var out []string
	walkErr := fs.WalkDir(sub, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		out = append(out, name)
		return nil
	})
	if walkErr != nil {
		return nil, walkErr
	}
	sort.Strings(out)
	return out, nil
}

// Read returns the bytes of a single embedded asset.
func Read(name string) ([]byte, error) {
	sub, err := FS()
	if err != nil {
		return nil, err
	}
	clean := normalize(name)
	data, err := fs.ReadFile(sub, clean)
	if err != nil {
		return nil, ErrNotFound
	}
	return data, nil
}

// Exists reports whether an embedded asset is present.
func Exists(name string) bool {
	_, err := Read(name)
	return err == nil
}

// ContentType reports the content type served for a file name.
func ContentType(name string) string {
	ext := strings.ToLower(path.Ext(name))
	if ct, ok := contentTypes[ext]; ok {
		return ct
	}
	return "application/octet-stream"
}

// Handler returns an http.Handler serving the embedded assets. Requests
// for a directory resolve to its index document; anything missing gets
// a plain 404.
func Handler() (http.Handler, error) {
	sub, err := FS()
	if err != nil {
		return nil, err
	}
	return &handler{files: sub}, nil
}

// MustHandler is Handler but panics when the embedded tree is unusable.
func MustHandler() http.Handler {
	h, err := Handler()
	if err != nil {
		panic(err)
	}
	return h
}

type handler struct {
	files fs.FS
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	name := normalize(r.URL.Path)
	data, err := fs.ReadFile(h.files, name)
	if err != nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", ContentType(name))
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

// normalize maps a request path onto an embedded asset name.
func normalize(name string) string {
	clean := path.Clean("/" + strings.TrimSpace(name))
	clean = strings.TrimPrefix(clean, "/")
	if clean == "" || clean == "." || strings.HasSuffix(name, "/") {
		return path.Join(clean, IndexFile)
	}
	return clean
}
