// Package flowmesh is the module root. It carries the embedded operator
// front-end so that the shipped binary is self contained: the web/
// directory lives next to this file and is compiled into the program by
// the go:embed directive below. internal/webui turns the embedded tree
// into an http.Handler.
package flowmesh

import "embed"

// WebFS holds the static assets of the read only operator view.
//
//go:embed web
var WebFS embed.FS

// WebRoot is the directory prefix the assets are stored under inside
// WebFS.
const WebRoot = "web"
