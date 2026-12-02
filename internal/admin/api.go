// Package admin serves the authenticated management API and metric scrapes.
package admin

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"factorypool/internal/config"
	"factorypool/internal/metrics"
	"factorypool/internal/pool"
	"factorypool/internal/proxy"
	"factorypool/internal/refresh"
	"factorypool/internal/store"
	"factorypool/internal/vault"
)

type Deps struct {
	Store       *store.Store
	Pool        *pool.Pool
	Refresher   *refresh.Refresher
	OAuth       *refresh.OAuth
	Vault       *vault.Vault
	Members     *proxy.Members
	Metrics     *metrics.Registry
	AdminDigest string
	Upstream    func() config.Upstream
	SetUpstream func(config.Upstream)
	SetModels   func([]store.ModelRow)
	HTTP        *http.Client
	SafeMode    func() bool
	Resume      func() error
}

type API struct {
	d Deps
	// Serialize identity admission and administrative metadata publication.
	// OAuth and probes run outside this lock, with at most four import workers.
	writeMu     sync.RWMutex
	importSlots chan struct{}
	// Pool has no metadata-only name setter. Keep persisted name changes here
	// until the next import or startup reload supplies them to the pool.
	names map[string]string
}

func New(d Deps) *API {
	if d.Metrics == nil {
		d.Metrics = metrics.NewRegistry()
	}
	if d.Upstream == nil {
		d.Upstream = config.DefaultUpstream
	}
	if d.SafeMode == nil {
		d.SafeMode = func() bool { return false }
	}
	var client http.Client
	if d.HTTP != nil {
		client = *d.HTTP
	}
	if client.Timeout == 0 {
		client.Timeout = 30 * time.Second
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	d.HTTP = &client
	a := &API{d: d, importSlots: make(chan struct{}, 4), names: make(map[string]string)}
	d.Metrics.GaugeVecFunc("fp_accounts", "state", func() map[string]float64 {
		s := d.Pool.Stats()
		return map[string]float64{"active": float64(s.Active), "cooling": float64(s.Cooling), "needs_login": float64(s.NeedsLogin), "disabled": float64(s.Disabled)}
	})
	d.Metrics.GaugeFunc("fp_inflight", func() float64 { return float64(d.Pool.Stats().Inflight) })
	d.Metrics.GaugeFunc("fp_queue_waiting", func() float64 { return float64(d.Pool.Stats().Waiting) })
	d.Metrics.GaugeVecFunc("fp_refresh_total", "result", func() map[string]float64 {
		counts := d.Refresher.Counts()
		values := make(map[string]float64, len(counts))
		for result, count := range counts {
			values[result] = float64(count)
		}
		return values
	})
	d.Metrics.GaugeFunc("fp_unpersisted_tokens", func() float64 { return float64(d.Refresher.Unpersisted()) })
	d.Metrics.GaugeFunc("fp_store_async_failed_total", func() float64 { return float64(d.Store.AsyncFailed()) })
	d.Metrics.GaugeFunc("fp_store_async_dropped_total", func() float64 { return float64(d.Store.AsyncDropped()) })
	return a
}

func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	a.route(mux, "/admin/api/overview", map[string]http.HandlerFunc{"GET": a.overview})
	a.route(mux, "/admin/api/accounts", map[string]http.HandlerFunc{"GET": a.accounts})
	a.route(mux, "/admin/api/accounts/import", map[string]http.HandlerFunc{"POST": a.importAccounts})
	a.route(mux, "/admin/api/accounts/{id}/enable", map[string]http.HandlerFunc{"POST": a.enableAccount})
	a.route(mux, "/admin/api/accounts/{id}/disable", map[string]http.HandlerFunc{"POST": a.disableAccount})
	a.route(mux, "/admin/api/accounts/{id}/refresh", map[string]http.HandlerFunc{"POST": a.refreshAccount})
	a.route(mux, "/admin/api/accounts/{id}", map[string]http.HandlerFunc{"PATCH": a.patchAccount, "DELETE": a.deleteAccount})
	a.route(mux, "/admin/api/members", map[string]http.HandlerFunc{"GET": a.listMembers, "POST": a.createMember})
	a.route(mux, "/admin/api/members/{id}", map[string]http.HandlerFunc{"GET": a.getMember, "PATCH": a.patchMember, "DELETE": a.deleteMember})
	a.route(mux, "/admin/api/usage", map[string]http.HandlerFunc{"GET": a.usage})
	a.route(mux, "/admin/api/models", map[string]http.HandlerFunc{"GET": a.getModels, "PUT": a.putModels})
	a.route(mux, "/admin/api/upstream", map[string]http.HandlerFunc{"GET": a.getUpstream, "PUT": a.putUpstream})
	a.route(mux, "/admin/api/refresh/resume", map[string]http.HandlerFunc{"POST": a.resume})
	a.route(mux, "/admin/api/audit", map[string]http.HandlerFunc{"GET": a.audit})
	a.route(mux, "/metrics", map[string]http.HandlerFunc{"GET": a.scrape})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) { writeError(w, 404, "route not found") })
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fields := strings.Fields(r.Header.Get("Authorization"))
		if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") || subtle.ConstantTimeCompare([]byte(vault.Digest(fields[1])), []byte(a.d.AdminDigest)) != 1 {
			writeError(w, 401, "invalid administrator token")
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (a *API) route(mux *http.ServeMux, path string, methods map[string]http.HandlerFunc) {
	allow := make([]string, 0, len(methods)+1)
	for method := range methods {
		allow = append(allow, method)
		if method == "GET" {
			allow = append(allow, "HEAD")
		}
	}
	slices.Sort(allow)
	mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
		method := r.Method
		if method == http.MethodHead {
			method = http.MethodGet
		}
		handler, ok := methods[method]
		if !ok {
			w.Header().Set("Allow", strings.Join(allow, ", "))
			writeError(w, 405, "method not allowed")
			return
		}
		if method != http.MethodGet {
			// Fixed route templates keep request content out of audit metadata.
			a.d.Store.Audit("admin", method+" "+path, "")
		}
		handler(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}
func storeError(w http.ResponseWriter, err error) {
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, 404, "resource not found")
		return
	}
	writeError(w, 500, "storage operation failed")
}
func decodeBody(w http.ResponseWriter, r *http.Request, value any) bool {
	decoder := json.NewDecoder(r.Body)
	if decoder.Decode(value) != nil {
		writeError(w, 400, "invalid JSON request")
		return false
	}
	if decoder.Decode(new(json.RawMessage)) != io.EOF {
		writeError(w, 400, "request must contain one JSON value")
		return false
	}
	return true
}
func intQuery(r *http.Request, name string, fallback, maximum int) (int, error) {
	value := r.URL.Query().Get(name)
	if value == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < 0 {
		return 0, errors.New("invalid query parameter")
	}
	if maximum > 0 {
		n = min(n, maximum)
	}
	return n, nil
}

func (a *API) overview(w http.ResponseWriter, r *http.Request) {
	version := "dev"
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
		version = info.Main.Version
	}
	s := a.d.Pool.Stats()
	writeJSON(w, 200, map[string]any{
		"stats":     map[string]int{"active": s.Active, "cooling": s.Cooling, "needs_login": s.NeedsLogin, "disabled": s.Disabled, "inflight": s.Inflight, "waiting": s.Waiting},
		"safe_mode": a.d.SafeMode(), "unpersisted": a.d.Refresher.Unpersisted(), "version": version,
	})
}
func (a *API) scrape(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	a.d.Metrics.WriteText(w)
}
func (a *API) resume(w http.ResponseWriter, r *http.Request) {
	if a.d.Resume == nil || a.d.Resume() != nil {
		writeError(w, 500, "could not resume refresh")
		return
	}
	writeJSON(w, 200, map[string]bool{"ok": true})
}
