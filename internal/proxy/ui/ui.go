// Package ui serves the embedded vramsched live dashboard. The HTML asset is
// public and contains no daemon data or credentials; every data/control call
// it makes goes through the daemon's admin-scoped routes.
package ui

import (
	_ "embed"
	"net/http"
)

//go:embed index.html
var indexHTML []byte

// RegisterRoutes mounts GET /ui and GET /ui/ serving the embedded dashboard.
func RegisterRoutes(mux *http.ServeMux) {
	serve := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodHead {
			return
		}
		_, _ = w.Write(indexHTML)
	}
	mux.HandleFunc("GET /ui", serve)
	mux.HandleFunc("GET /ui/", serve)
}
