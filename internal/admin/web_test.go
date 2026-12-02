package admin

import (
	"mime"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestWebServed(t *testing.T) {
	handler := WebHandler()
	for _, path := range []string{"/", "/app.js", "/style.css"} {
		t.Run(path, func(t *testing.T) {
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
			if w.Code != http.StatusOK {
				t.Fatalf("GET %s status = %d, want 200", path, w.Code)
			}
			if w.Body.Len() == 0 {
				t.Fatalf("GET %s returned an empty body", path)
			}
			if path == "/" {
				mediaType, _, err := mime.ParseMediaType(w.Header().Get("Content-Type"))
				if err != nil || mediaType != "text/html" {
					t.Fatalf("GET / Content-Type = %q, want text/html", w.Header().Get("Content-Type"))
				}
				if !strings.Contains(w.Body.String(), "Factory 账号池") {
					t.Fatal("GET / missing page title Factory 账号池")
				}
			}
		})
	}
}
