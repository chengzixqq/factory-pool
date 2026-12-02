package admin

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"factorypool/internal/config"
	"factorypool/internal/metrics"
	"factorypool/internal/mockupstream"
	"factorypool/internal/pool"
	"factorypool/internal/proxy"
	"factorypool/internal/refresh"
	"factorypool/internal/store"
	"factorypool/internal/vault"
)

const adminToken = "test-admin-secret"

type fixture struct {
	a        *API
	d        Deps
	s        *store.Store
	p        *pool.Pool
	r        *refresh.Refresher
	v        *vault.Vault
	m        *mockupstream.Server
	upstream atomic.Pointer[config.Upstream]
	models   atomic.Pointer[proxy.ModelMap]
	safe     atomic.Bool
}

func newFixture(t *testing.T, paused bool) *fixture {
	t.Helper()
	f := &fixture{}
	f.m = mockupstream.New()
	t.Cleanup(f.m.Close)
	dir := t.TempDir()
	var err error
	f.s, err = store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.s.Close(); err != nil {
			t.Error(err)
		}
	})
	f.v, err = vault.New(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	f.p = pool.New(pool.Options{DefaultCap: 2, QueueMax: 10, QueueWait: time.Second})
	up := config.DefaultUpstream()
	up.TokenURL = f.m.URL + "/token"
	up.MessagesURL = f.m.URL + "/v1/messages"
	up.ModelsURL = f.m.URL + "/models"
	f.upstream.Store(&up)
	f.models.Store(proxy.NewModelMap(nil))
	f.safe.Store(paused)
	oauth := &refresh.OAuth{Upstream: func() config.Upstream { return *f.upstream.Load() }}
	f.r = refresh.New(oauth, f.p, f.s, f.v, refresh.Options{DataDir: dir, Paused: paused, Concurrency: 4, Rate: 10000})
	f.d = Deps{Store: f.s, Pool: f.p, Refresher: f.r, OAuth: oauth, Vault: f.v, Members: proxy.NewMembers(nil), Metrics: metrics.NewRegistry(), AdminDigest: vault.Digest(adminToken), Upstream: oauth.Upstream, SafeMode: f.safe.Load,
		SetUpstream: func(u config.Upstream) { f.upstream.Store(&u) },
		SetModels:   func(rows []store.ModelRow) { f.models.Store(proxy.NewModelMap(rows)) },
		Resume:      func() error { f.safe.Store(false); f.r.Resume(); return nil },
	}
	f.a = New(f.d)
	return f
}
func (f *fixture) request(method, path, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+adminToken)
	w := httptest.NewRecorder()
	f.a.Handler().ServeHTTP(w, r)
	return w
}
func decode[T any](t *testing.T, w *httptest.ResponseRecorder, status int) T {
	t.Helper()
	if w.Code != status {
		t.Fatalf("HTTP status = %d, want %d", w.Code, status)
	}
	var value T
	if err := json.Unmarshal(w.Body.Bytes(), &value); err != nil {
		t.Fatalf("invalid JSON response: %v", err)
	}
	return value
}
func flushStore(t *testing.T, s *store.Store) {
	t.Helper()
	if err := s.SetMeta(t.Context(), "test-barrier", "done"); err != nil {
		t.Fatal(err)
	}
}
func importOne(t *testing.T, f *fixture, identity string) string {
	t.Helper()
	results := f.a.Import(t.Context(), f.m.Issue(identity))
	if len(results) != 1 || results[0].Error != "" || results[0].AccountID == "" {
		t.Fatal("import did not adopt one valid account")
	}
	return results[0].AccountID
}

func TestAdminAuthRequired(t *testing.T) {
	f := newFixture(t, false)
	for _, header := range []string{"", "Bearer wrong", "Basic " + adminToken, "Bearer " + adminToken + " extra"} {
		r := httptest.NewRequest("GET", "/admin/api/overview", nil)
		r.Header.Set("Authorization", header)
		w := httptest.NewRecorder()
		f.a.Handler().ServeHTTP(w, r)
		decode[map[string]any](t, w, 401)
	}
	overview := decode[map[string]any](t, f.request("GET", "/admin/api/overview", ""), 200)
	for _, key := range []string{"stats", "safe_mode", "unpersisted", "version"} {
		if _, ok := overview[key]; !ok {
			t.Errorf("overview missing %s", key)
		}
	}
}

func TestAccountsListPagination(t *testing.T) {
	f := newFixture(t, false)
	race := false
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "-race" && setting.Value == "true" {
				race = true
			}
		}
	}
	checkLatency := func(elapsed time.Duration) {
		t.Helper()
		t.Logf("pagination elapsed = %s, race = %t", elapsed, race)
		// The 50ms budget measures the production build. Race instrumentation
		// checks the same pagination, ordering and counts with added CPU overhead.
		if !race && elapsed >= 50*time.Millisecond {
			t.Fatalf("pagination took %s, want <50ms", elapsed)
		}
	}
	for i := range 10000 {
		f.p.Upsert(pool.AccountInit{ID: fmt.Sprintf("%032x", i), Name: fmt.Sprintf("account-%05d", i), Identity: fmt.Sprint(i), State: pool.Active, AccessExp: time.Now().Add(time.Hour)})
	}
	start := time.Now()
	w := f.request("GET", "/admin/api/accounts?limit=50&offset=100&state=active", "")
	elapsed := time.Since(start)
	got := decode[struct {
		Items []struct{ ID, Name, State string }
		Total int
	}](t, w, 200)
	if len(got.Items) != 50 || got.Total != 10000 {
		t.Fatalf("got %d items, total %d", len(got.Items), got.Total)
	}
	if got.Items[0].Name != "account-00100" || got.Items[49].Name != "account-00149" {
		t.Fatal("pagination order or offset incorrect")
	}
	checkLatency(elapsed)
	limited := decode[struct {
		Items []json.RawMessage
		Total int
	}](t, f.request("GET", "/admin/api/accounts?limit=500", ""), 200)
	if len(limited.Items) != 200 || limited.Total != 10000 {
		t.Fatal("account limit was not capped at 200")
	}
	id := fmt.Sprintf("%032x", 0)
	if err := f.s.InsertAccount(t.Context(), store.AccountRow{ID: id, Name: "account-00000", State: "active", Cred: []byte{}}); err != nil {
		t.Fatal(err)
	}
	decode[map[string]any](t, f.request("PATCH", "/admin/api/accounts/"+id, `{"name":"zz-renamed"}`), 200)
	start = time.Now()
	w = f.request("GET", "/admin/api/accounts?limit=50&offset=100&state=active", "")
	elapsed = time.Since(start)
	renamed := decode[struct {
		Items []accountView
		Total int
	}](t, w, 200)
	if len(renamed.Items) != 50 || renamed.Total != 10000 || renamed.Items[0].Name != "account-00101" {
		t.Fatal("pagination after renaming lost ordering or counts")
	}
	checkLatency(elapsed)
}

func TestAccountStateAndMetadataRoutes(t *testing.T) {
	f := newFixture(t, false)
	id := importOne(t, f, "metadata")
	decode[map[string]any](t, f.request("POST", "/admin/api/accounts/"+id+"/disable", ""), 200)
	snap, _ := f.p.Get(id)
	row, err := f.s.LoadAccount(t.Context(), id)
	if err != nil || snap.State != pool.Disabled || row.State != "disabled" {
		t.Fatal("disable was not durable and live")
	}
	decode[map[string]any](t, f.request("POST", "/admin/api/accounts/"+id+"/enable", ""), 200)
	decode[map[string]any](t, f.request("PATCH", "/admin/api/accounts/"+id, `{"name":"renamed","concurrency":7}`), 200)
	snap, _ = f.p.Get(id)
	row, err = f.s.LoadAccount(t.Context(), id)
	listed := decode[struct{ Items []accountView }](t, f.request("GET", "/admin/api/accounts?q=renamed", ""), 200)
	if err != nil || len(listed.Items) != 1 || listed.Items[0].Name != "renamed" || snap.Cap != 7 || row.Name != "renamed" || row.Concurrency != 7 || snap.State != pool.Active {
		t.Fatal("patch or enable did not update durable and live metadata")
	}
	decode[map[string]any](t, f.request("POST", "/admin/api/accounts/"+id+"/refresh", ""), 200)
	if f.m.RefreshCount("metadata") != 2 {
		t.Fatal("refresh endpoint did not rotate")
	}
	flushStore(t, f.s)
	audit, err := f.s.ListAudit(t.Context(), 100)
	if err != nil || len(audit) < 5 {
		t.Fatal("account mutations missing audit records")
	}
}

func TestActiveAccountSuppressesHistoricalError(t *testing.T) {
	f := newFixture(t, false)
	f.p.Upsert(pool.AccountInit{ID: "active", Name: "active", State: pool.Active, LastError: "upstream 429", AccessExp: time.Now().Add(time.Hour)})
	f.p.Upsert(pool.AccountInit{ID: "disabled", Name: "disabled", State: pool.Disabled, LastError: "验证失败: 500"})
	got := decode[struct {
		Items []struct {
			ID, State string
			LastError string `json:"last_error"`
		}
	}](t, f.request("GET", "/admin/api/accounts", ""), 200)
	if len(got.Items) != 2 {
		t.Fatal("missing accounts")
	}
	for _, row := range got.Items {
		if row.ID == "active" && (row.State != "active" || row.LastError != "") {
			t.Fatal("healthy active account exposes stale error")
		}
		if row.ID == "disabled" && (row.State != "disabled" || row.LastError != "验证失败: 500") {
			t.Fatal("disabled account lost actionable error")
		}
	}
}

func TestAccountRenamePreservesPendingGeneration(t *testing.T) {
	f := newFixture(t, false)
	id := importOne(t, f, "rename-pending")
	_, before, _ := f.p.Credentials(id)
	f.p.UpdateToken(id, "pending-access", "pending-refresh", time.Now().Add(time.Hour), before+1)
	f.p.MarkNeedsLogin(id, "login required")
	decode[map[string]any](t, f.request("PATCH", "/admin/api/accounts/"+id, `{"name":"zz-renamed","concurrency":5}`), 200)
	token, version, _ := f.p.Credentials(id)
	snap, _ := f.p.Get(id)
	if token != "pending-refresh" || version != before+1 || snap.State != pool.NeedsLogin || snap.Cap != 5 {
		t.Fatal("metadata update replaced the pending credentials or account state")
	}
	row, err := f.s.LoadAccount(t.Context(), id)
	if err != nil || row.Name != "zz-renamed" || row.Concurrency != 5 {
		t.Fatal("renamed metadata was not persisted")
	}
	got := decode[struct {
		Items []accountView
		Total int
	}](t, f.request("GET", "/admin/api/accounts?q=zz-renamed", ""), 200)
	if got.Total != 1 || len(got.Items) != 1 || got.Items[0].Name != "zz-renamed" || got.Items[0].ID != id {
		t.Fatal("renamed account was not immediately searchable")
	}
	f.p.Upsert(pool.AccountInit{ID: "other", Name: "aa-first", State: pool.Active})
	got = decode[struct {
		Items []accountView
		Total int
	}](t, f.request("GET", "/admin/api/accounts?limit=1&offset=1", ""), 200)
	if got.Total != 2 || len(got.Items) != 1 || got.Items[0].Name != "zz-renamed" {
		t.Fatal("pagination did not use the updated name ordering")
	}
}

func TestEnableAccountPreservesNeedsLogin(t *testing.T) {
	f := newFixture(t, false)
	id := importOne(t, f, "needs-login")
	f.p.MarkNeedsLogin(id, "login required")
	state, reason := "needs_login", "login required"
	if err := f.s.PatchAccount(t.Context(), id, store.AccountPatch{State: &state, LastError: &reason}); err != nil {
		t.Fatal(err)
	}
	decode[map[string]any](t, f.request("POST", "/admin/api/accounts/"+id+"/enable", ""), 200)
	row, err := f.s.LoadAccount(t.Context(), id)
	snap, _ := f.p.Get(id)
	if err != nil || row.State != snap.State.String() || row.State != "needs_login" || row.LastError != snap.LastError {
		t.Fatal("enable made durable state disagree with the live login requirement")
	}
}

func TestMemberSecretShownOnce(t *testing.T) {
	f := newFixture(t, false)
	member := decode[struct{ ID, Key, Prefix string }](t, f.request("POST", "/admin/api/members", `{"name":"member","rpm":30,"concurrency":2}`), 201)
	if member.ID == "" || len(member.ID) != 32 || !strings.HasPrefix(member.Key, "fpk_") || !strings.HasPrefix(member.Key, member.Prefix) {
		t.Fatal("member identifier or generated secret invalid")
	}
	rows, err := f.s.LoadMembers(t.Context())
	if err != nil || len(rows) != 1 || rows[0].Digest != vault.Digest(member.Key) || !rows[0].Enabled {
		t.Fatal("member secret was not stored as a digest")
	}
	for _, path := range []string{"/admin/api/members", "/admin/api/members/" + member.ID} {
		w := f.request("GET", path, "")
		if w.Code != 200 || strings.Contains(w.Body.String(), member.Key) || strings.Contains(w.Body.String(), rows[0].Digest) {
			t.Fatal("member read leaked secret or digest")
		}
	}
	r := httptest.NewRequest("GET", "/v1/models", nil)
	r.Header.Set("x-api-key", member.Key)
	if mem, ok := f.d.Members.Authenticate(r); !ok || mem.ID != member.ID {
		t.Fatal("created member is not usable immediately")
	}
	w := f.request("PATCH", "/admin/api/members/"+member.ID, `{"name":"changed","enabled":false,"rpm":4,"concurrency":1}`)
	decode[map[string]any](t, w, 200)
	if strings.Contains(w.Body.String(), member.Key) {
		t.Fatal("patch leaked member secret")
	}
	if _, ok := f.d.Members.Authenticate(r); ok {
		t.Fatal("disabled member remains authenticated")
	}
	decode[map[string]any](t, f.request("DELETE", "/admin/api/members/"+member.ID, ""), 200)
	rows, err = f.s.LoadMembers(t.Context())
	if err != nil || len(rows) != 0 {
		t.Fatal("member deletion did not persist")
	}
}

func TestDeleteAccountWhileInFlight(t *testing.T) {
	f := newFixture(t, false)
	id := importOne(t, f, "leased")
	lease, err := f.p.Acquire(t.Context(), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release(0)
	decode[map[string]any](t, f.request("DELETE", "/admin/api/accounts/"+id, ""), 200)
	if _, ok := f.p.Get(id); ok {
		t.Fatal("deleted leased account remains in pool")
	}
	// Exercise the live upstream using the already granted lease after removal.
	req := httptest.NewRequest("POST", f.m.URL+"/v1/messages", strings.NewReader(`{"model":"mock","stream":false}`))
	req.RequestURI = ""
	req.Header.Set("Authorization", "Bearer "+lease.AccessToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal("in-flight credential became unusable")
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatal("in-flight upstream request failed after deletion")
	}
	lease.Release(42)
	if f.p.Stats().Inflight != 0 {
		t.Fatal("in-flight removal leaked reservation")
	}
	if _, err := f.s.LoadAccount(t.Context(), id); err != store.ErrNotFound {
		t.Fatal("deleted account still persisted")
	}
}

func TestModelsReplaceLive(t *testing.T) {
	f := newFixture(t, false)
	decode[struct{ ID, Key string }](t, f.request("POST", "/admin/api/members", `{"name":"models"}`), 201)
	rows, _ := f.s.LoadMembers(t.Context())
	// A fixed test member lets this assertion target model publication.
	f.d.Members.Upsert(store.MemberRow{ID: "model-reader", Digest: vault.Digest("model-key"), Enabled: true})
	handler := proxy.NewHandler(proxy.Deps{Pool: f.p, Members: f.d.Members, Models: f.models.Load, Upstream: f.d.Upstream, Metrics: f.d.Metrics})
	decode[[]map[string]any](t, f.request("PUT", "/admin/api/models", `[{"alias":"visible","upstream":"real","listed":true},{"alias":"hidden","upstream":"other","listed":false}]`), 200)
	req := httptest.NewRequest("GET", "/v1/models", nil)
	req.Header.Set("x-api-key", "model-key")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	result := decode[struct{ Data []struct{ ID string } }](t, w, 200)
	if len(result.Data) != 1 || result.Data[0].ID != "visible" || len(rows) != 1 {
		t.Fatal("new model listing not published live")
	}
	persisted, err := f.s.LoadModels(t.Context())
	if err != nil || len(persisted) != 2 {
		t.Fatal("model replacement not persisted")
	}
	decode[[]map[string]any](t, f.request("PUT", "/admin/api/models", `[]`), 200)
	if len(f.models.Load().Listed()) != 0 {
		t.Fatal("empty model replacement was ignored")
	}
}

func TestUpstreamPutValidates(t *testing.T) {
	f := newFixture(t, false)
	before := f.upstream.Load()
	decode[map[string]any](t, f.request("PUT", "/admin/api/upstream", `{"static_headers":{"Authorization":"forbidden-secret"}}`), 400)
	if f.upstream.Load() != before {
		t.Fatal("invalid config was published")
	}
	if _, err := f.s.GetSetting(t.Context(), "upstream"); err != store.ErrNotFound {
		t.Fatal("invalid config was saved")
	}
	got := decode[config.Upstream](t, f.request("PUT", "/admin/api/upstream", `{"token_url":"https://example.test/token"}`), 200)
	if got.MessagesURL != config.DefaultUpstream().MessagesURL || got.QuotaCooldown != "1h" || f.upstream.Load().TokenURL != "https://example.test/token" {
		t.Fatal("upstream decoding did not apply defaults or publish")
	}
	saved, err := f.s.GetSetting(t.Context(), "upstream")
	var persisted config.Upstream
	if err != nil || json.Unmarshal([]byte(saved), &persisted) != nil || persisted.TokenURL != got.TokenURL {
		t.Fatal("upstream not durably stored")
	}
}

func TestUsageGroupBy(t *testing.T) {
	f := newFixture(t, false)
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC).Unix()
	for _, row := range []store.UsageRecord{
		{At: at, MemberID: "m1", AccountID: "a1", Model: "model", Status: "ok", Input: 10, Output: 5, CacheRead: 3, CacheWrite: 2},
		{At: at + 1, MemberID: "m1", AccountID: "a2", Model: "model", Status: "upstream_error", Input: 7, Output: 1},
		{At: at + 2, MemberID: "m2", AccountID: "a1", Model: "model", Status: "ok", Input: 2, Output: 8},
	} {
		if !f.s.RecordUsage(row) {
			t.Fatal("usage enqueue failed")
		}
	}
	flushStore(t, f.s)
	got := decode[[]struct {
		Key                             string
		Requests, Errors, Input, Output int64
		CacheRead                       int64 `json:"cache_read"`
		CacheWrite                      int64 `json:"cache_write"`
	}](t, f.request("GET", fmt.Sprintf("/admin/api/usage?group_by=member&from=%d&to=%d", at-43200, at+43200), ""), 200)
	if len(got) != 2 || got[0].Key != "m1" || got[0].Requests != 2 || got[0].Errors != 1 || got[0].Input != 17 || got[0].Output != 6 || got[0].CacheRead != 3 || got[0].CacheWrite != 2 || got[1].Requests != 1 {
		t.Fatal("member usage aggregates incorrect")
	}
}

func TestMetrics(t *testing.T) {
	f := newFixture(t, false)
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	f.a.Handler().ServeHTTP(w, req)
	decode[map[string]any](t, w, 401)
	id := importOne(t, f, "metrics")
	if err := f.r.RefreshNow(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	f.d.Metrics.Counter("fp_requests_total", "status", "ok").Inc()
	f.d.Metrics.Counter("fp_usage_dropped_total").Inc()
	f.d.Metrics.Counter("fp_upstream_responses_total", "code", "200").Inc()
	w = f.request("GET", "/metrics", "")
	if w.Code != 200 {
		t.Fatal("authorized metrics unavailable")
	}
	for _, sample := range []string{
		`fp_accounts{state="active"} 1`, `fp_accounts{state="disabled"} 0`,
		"fp_inflight 0", "fp_queue_waiting 0", `fp_refresh_total{result="success"} 1`,
		`fp_refresh_total{result="persist_failed"} 0`, "fp_unpersisted_tokens 0",
		"fp_store_async_failed_total 0", "fp_store_async_dropped_total 0",
		`fp_requests_total{status="ok"} 1`, "fp_usage_dropped_total 1", `fp_upstream_responses_total{code="200"} 1`,
	} {
		if !strings.Contains(w.Body.String(), sample+"\n") {
			t.Errorf("missing metric %s", sample)
		}
	}
	f.p.SetDisabled(id, true)
	w = f.request("GET", "/metrics", "")
	if !strings.Contains(w.Body.String(), `fp_accounts{state="disabled"} 1`) {
		t.Fatal("metric is not a live gauge")
	}
}

func TestResume(t *testing.T) {
	f := newFixture(t, true)
	if !f.safe.Load() || !f.r.Paused() {
		t.Fatal("fixture must start paused")
	}
	decode[map[string]any](t, f.request("POST", "/admin/api/refresh/resume", ""), 200)
	result := decode[struct {
		Safe bool `json:"safe_mode"`
	}](t, f.request("GET", "/admin/api/overview", ""), 200)
	if result.Safe || f.r.Paused() {
		t.Fatal("resume did not clear safe mode and pause")
	}
}

func TestValidationErrorsAreJSON(t *testing.T) {
	f := newFixture(t, false)
	for _, tc := range []struct {
		method, path, body string
		status             int
	}{
		{"GET", "/admin/api/accounts?offset=-1", "", 400},
		{"GET", "/admin/api/accounts?state=invalid", "", 400},
		{"GET", "/admin/api/accounts?limit=abc", "", 400},
		{"GET", "/admin/api/usage?group_by=bad", "", 400},
		{"GET", "/admin/api/usage?from=bad", "", 400},
		{"GET", "/admin/api/usage?from=5&to=3", "", 400},
		{"GET", "/admin/api/audit?limit=-1", "", 400},
		{"POST", "/admin/api/members", `{"rpm":-1}`, 400},
		{"PUT", "/admin/api/models", `[{"alias":"x","upstream":"a"},{"alias":"x","upstream":"b"}]`, 400},
		{"PUT", "/admin/api/upstream", `{} {}`, 400},
		{"POST", "/admin/api/accounts/import", `{"text":`, 400},
		{"DELETE", "/admin/api/accounts/missing", "", 404},
		{"PATCH", "/admin/api/members/missing", `{"name":"x"}`, 404},
		{"GET", "/admin/api/missing", "", 404},
		{"POST", "/admin/api/overview", "", 405},
	} {
		t.Run(tc.method+tc.path, func(t *testing.T) { decode[map[string]any](t, f.request(tc.method, tc.path, tc.body), tc.status) })
	}
}

func TestAuditDoesNotContainImportedOrMemberSecrets(t *testing.T) {
	f := newFixture(t, false)
	token := f.m.Issue("audit")
	body, _ := json.Marshal(map[string]string{"text": token})
	results := decode[[]ImportResult](t, f.request("POST", "/admin/api/accounts/import", string(body)), 200)
	if len(results) != 1 || results[0].Error != "" {
		t.Fatal("HTTP import failed")
	}
	member := decode[struct{ Key string }](t, f.request("POST", "/admin/api/members", `{"name":"audit"}`), 201)
	flushStore(t, f.s)
	w := f.request("GET", "/admin/api/audit?limit=50", "")
	audit := decode[[]json.RawMessage](t, w, 200)
	if len(audit) < 2 || strings.Contains(w.Body.String(), token) || strings.Contains(w.Body.String(), member.Key) {
		t.Fatal("audit missing events or leaking secrets")
	}
}

// Guard the exact dependency signature used by the next wiring task.
var _ func(context.Context, string) []ImportResult = (&API{}).Import

func TestUpstreamValidationReportsFieldWithoutEchoingInput(t *testing.T) {
	f := newFixture(t, false)
	w := f.request("PUT", "/admin/api/upstream", `{"token_url":"secret-token-value"}`)
	if w.Code != 400 || !strings.Contains(w.Body.String(), "token_url") || !strings.Contains(w.Body.String(), "absolute HTTP or HTTPS URL") || strings.Contains(w.Body.String(), "secret-token-value") {
		t.Fatalf("unsafe or unhelpful validation response = %d %s", w.Code, w.Body.String())
	}
}

func TestManualRefreshReportsMissingLocalCredential(t *testing.T) {
	f := newFixture(t, false)
	f.p.Upsert(pool.AccountInit{ID: "damaged", State: pool.NeedsLogin, LastError: "凭据无法解密"})
	w := f.request("POST", "/admin/api/accounts/damaged/refresh", "")
	if w.Code != 409 || !strings.Contains(w.Body.String(), "本地") {
		t.Fatalf("missing credential response = %d %s", w.Code, w.Body.String())
	}
}

func TestRefreshWhileDisabledRepairsRefreshLoginBeforeEnable(t *testing.T) {
	f := newFixture(t, false)
	id := importOne(t, f, "disabled-refresh")
	reason, state := "刷新令牌已失效", "needs_login"
	f.p.MarkNeedsLogin(id, reason)
	if err := f.s.PatchAccount(t.Context(), id, store.AccountPatch{State: &state, LastError: &reason}); err != nil {
		t.Fatal(err)
	}
	decode[map[string]any](t, f.request("POST", "/admin/api/accounts/"+id+"/disable", ""), 200)
	decode[map[string]any](t, f.request("POST", "/admin/api/accounts/"+id+"/refresh", ""), 200)
	decode[map[string]any](t, f.request("POST", "/admin/api/accounts/"+id+"/enable", ""), 200)
	snap, _ := f.p.Get(id)
	row, err := f.s.LoadAccount(t.Context(), id)
	if err != nil || snap.State != pool.Active || row.State != "active" {
		t.Fatalf("refresh did not repair disabled account: %+v %s %v", snap, row.State, err)
	}
}
