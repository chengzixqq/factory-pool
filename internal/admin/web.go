package admin

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed web
var web embed.FS

// WebHandler serves the embedded console. Mount it alongside the authenticated
// API handler at GET / when assembling the application's HTTP routes.
func WebHandler() http.Handler {
	assets, err := fs.Sub(web, "web")
	if err != nil {
		panic(err)
	}
	files := http.FileServer(http.FS(assets))
	mux := http.NewServeMux()
	mux.Handle("GET /{$}", files)
	mux.Handle("GET /app.js", files)
	mux.Handle("GET /style.css", files)
	return mux
}
