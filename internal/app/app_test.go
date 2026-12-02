package app

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"factorypool/internal/admin"
	"factorypool/internal/config"
	"factorypool/internal/mockupstream"
	"factorypool/internal/pool"
	"factorypool/internal/refresh"
	"factorypool/internal/store"
	"factorypool/internal/vault"
)

func testConfig(t *testing.T) config.Config {
	t.Helper()
	cfg, err := config.Load(func(string) string { return "" })
	check(t, err)
	cfg.DataDir = filepath.Join(t.TempDir(), "data")
	cfg.Listen = "127.0.0.1:0"
	cfg.AdminToken = "test-admin"
	cfg.MasterKeyB64 = base64.StdEncoding.EncodeToString(make([]byte, 32))
	return cfg
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func openApp(t *testing.T, cfg config.Config) *App {
	t.Helper()
	a, err := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	check(t, err)
	t.Cleanup(func() { check(t, a.store.Close()) })
	return a
}

func request(t *testing.T, a *App, method, path, token, body string, want int) []byte {
	t.Helper()
	w := httptest.NewRecorder()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	a.Handler().ServeHTTP(w, req)
	if w.Code != want {
		t.Fatalf("%s %s status = %d, want %d", method, path, w.Code, want)
	}
	return w.Body.Bytes()
}

func TestHealthz(t *testing.T) {
	a := openApp(t, testConfig(t))
	body := request(t, a, "GET", "/healthz", "", "", 200)
	if strings.TrimSpace(string(body)) != `{"ok":true}` {
		t.Errorf("unexpected health response")
	}
	for _, path := range []string{"/", "/app.js", "/style.css"} {
		w := httptest.NewRecorder()
		a.Handler().ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 200 || w.Header().Get("Content-Security-Policy") != "default-src 'self'; frame-ancestors 'none'" || w.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Errorf("GET %s missing public asset or security headers", path)
		}
	}
	request(t, a, "GET", "/metrics", "", "", 401)
	request(t, a, "GET", "/admin/api/overview", "", "", 401)
}

func TestAdminTokenFileCreated(t *testing.T) {
	cfg := testConfig(t)
	cfg.AdminToken, cfg.MasterKeyB64 = "", ""
	var logs bytes.Buffer
	a, err := New(cfg, slog.New(slog.NewTextHandler(&logs, nil)))
	check(t, err)
	defer a.store.Close()
	path := filepath.Join(cfg.DataDir, "admin.token")
	info, err := os.Stat(path)
	check(t, err)
	if info.Mode().Perm() != 0600 {
		t.Fatalf("admin.token mode = %o, want 600", info.Mode().Perm())
	}
	data, err := os.ReadFile(path)
	check(t, err)
	token := strings.TrimSpace(string(data))
	if token == "" || strings.Contains(logs.String(), token) || !strings.Contains(logs.String(), path) {
		t.Fatal("missing token or unsafe creation log")
	}
	request(t, a, "GET", "/metrics", token, "", 200)
	check(t, a.store.Close())
	a = openApp(t, cfg)
	request(t, a, "GET", "/metrics", token, "", 200)
}

func TestStartup10kAccountsUnder1s(t *testing.T) {
	cfg := testConfig(t)
	s, err := store.Open(cfg.DataDir)
	check(t, err)
	check(t, s.Close())
	db, err := sql.Open("sqlite", filepath.Join(cfg.DataDir, "pool.db"))
	check(t, err)
	defer db.Close()
	tx, err := db.Begin()
	check(t, err)
	defer tx.Rollback()
	stmt, err := tx.Prepare(`INSERT INTO accounts(id, identity, name, state, last_error, concurrency, cred,
		cred_version, access_exp, cooldown_until, refreshed_at, created_at) VALUES (?, ?, '', 'active', '', 0, ?, 1, ?, 0, 0, 0)`)
	check(t, err)
	v, err := vault.New(make([]byte, 32))
	check(t, err)
	exp := time.Now().Add(8 * time.Hour).Unix()
	for i := range 10000 {
		id := fmt.Sprintf("account-%05d", i)
		_, err := stmt.Exec(id, id, refresh.SealCred(v, id, "access", "refresh"), exp)
		check(t, err)
	}
	check(t, stmt.Close())
	check(t, tx.Commit())
	check(t, db.Close())
	// Run startup in virtual time, but measure its wall-clock upper bound
	// outside the bubble. The interval also includes Stats and store.Close.
	start := time.Now()
	synctest.Test(t, func(t *testing.T) {
		a := openApp(t, cfg)
		if n := a.pool.Stats().Active; n != 10000 {
			t.Fatalf("loaded %d active accounts, want 10000", n)
		}
	})
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Errorf("startup and cleanup took %v, want <1s", elapsed)
	} else {
		t.Logf("New loaded 10000 encrypted accounts within %v (including cleanup)", elapsed)
	}
}

func start(t *testing.T, run func(context.Context) error) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	stop := sync.OnceFunc(func() { cancel(); check(t, <-done) })
	t.Cleanup(stop)
	return stop
}

func TestRestartKeepsRotatedTokens(t *testing.T) {
	mock := mockupstream.New()
	defer mock.Close()
	cfg := testConfig(t)
	a := openApp(t, cfg)
	stop := start(t, a.Run)
	up := config.DefaultUpstream()
	up.TokenURL, up.MessagesURL = mock.URL+"/token", mock.URL+"/v1/messages"
	settings, err := json.Marshal(up)
	check(t, err)
	request(t, a, "PUT", "/admin/api/upstream", cfg.AdminToken, string(settings), 200)
	input, err := json.Marshal(map[string]string{"text": mock.Issue("rotating")})
	check(t, err)
	var imported []admin.ImportResult
	check(t, json.Unmarshal(request(t, a, "POST", "/admin/api/accounts/import", cfg.AdminToken, string(input), 200), &imported))
	if len(imported) != 1 || imported[0].AccountID == "" || imported[0].Error != "" {
		t.Fatal("account import failed")
	}
	id := imported[0].AccountID
	rotate := func(a *App, version int64) {
		request(t, a, "POST", "/admin/api/accounts/"+id+"/refresh", cfg.AdminToken, "", 200)
		row, err := a.store.LoadAccount(t.Context(), id)
		check(t, err)
		if row.CredVersion != version || a.refresher.Counts()["invalid_grant"] != 0 {
			t.Fatalf("rotation did not commit generation %d", version)
		}
	}
	rotate(a, 2)
	stop()
	restarted := openApp(t, cfg)
	stop = start(t, restarted.Run)
	rotate(restarted, 3)
	stop()
	if n := mock.RefreshCount("rotating"); n != 3 {
		t.Errorf("token requests = %d, want 3", n)
	}
}

// A listener over net.Pipe lets the real HTTP server and client block durably
// inside synctest. A TCP Accept in the bubble would stop the clock advancing.
type pipeListener struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newListener() *pipeListener {
	return &pipeListener{conns: make(chan net.Conn), closed: make(chan struct{})}
}
func (l *pipeListener) Addr() net.Addr { return &net.TCPAddr{} }
func (l *pipeListener) Close() error   { l.once.Do(func() { close(l.closed) }); return nil }
func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}
func (l *pipeListener) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	client, server := net.Pipe()
	select {
	case l.conns <- server:
		return client, nil
	case <-l.closed:
	case <-ctx.Done():
	}
	client.Close()
	server.Close()
	return nil, net.ErrClosed
}

func seedProxy(t *testing.T, s *store.Store, url string, tokens refresh.TokenSet) {
	t.Helper()
	v, err := vault.New(make([]byte, 32))
	check(t, err)
	up := config.DefaultUpstream()
	up.MessagesURL, up.TokenURL = url+"/v1/messages", url+"/token"
	data, err := json.Marshal(up)
	check(t, err)
	check(t, s.PutSetting(t.Context(), "upstream", string(data)))
	check(t, s.ReplaceModels(t.Context(), []store.ModelRow{{Alias: "alias", Upstream: "mock-model", Listed: true}}))
	check(t, s.InsertMember(t.Context(), store.MemberRow{ID: "member", Digest: vault.Digest("member-key"), Enabled: true}))
	check(t, s.InsertAccount(t.Context(), store.AccountRow{ID: "id", Identity: "user", State: "active", Cred: refresh.SealCred(v, "id", tokens.Access, tokens.Refresh), CredVersion: 1, AccessExp: tokens.Expires.Unix()}))
}

func TestFromBackupStartsPaused(t *testing.T) {
	mock := mockupstream.New()
	defer mock.Close()
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig(t)
		source, err := store.Open(t.TempDir())
		check(t, err)
		defer source.Close()
		up := config.DefaultUpstream()
		up.TokenURL = mock.URL + "/token"
		oauth := refresh.OAuth{
			HTTP:     &http.Client{Transport: &http.Transport{DisableKeepAlives: true}},
			Upstream: func() config.Upstream { return up },
		}
		ts, err := oauth.Refresh(t.Context(), mock.Issue("user"))
		check(t, err)
		seedProxy(t, source, mock.URL, ts)
		check(t, os.MkdirAll(cfg.DataDir, 0700))
		check(t, source.Backup(t.Context(), filepath.Join(cfg.DataDir, "pool.db")))
		check(t, source.Close())

		a := openApp(t, cfg)
		a.client.Transport.(*http.Transport).DisableKeepAlives = true
		listener := newListener()
		start(t, func(ctx context.Context) error { return a.serve(ctx, listener) })
		if !a.SafeMode() {
			t.Fatal("backup started with refresh enabled")
		}
		before := mock.RefreshCount("user")
		a.refresher.Urgent("id") // Make a job due throughout the pause window.
		time.Sleep(500 * time.Millisecond)
		synctest.Wait()
		if mock.RefreshCount("user") != before {
			t.Fatal("backup rotated while paused")
		}
		body := request(t, a, "POST", "/v1/messages", "member-key", `{"model":"alias","messages":[]}`, 200)
		if !bytes.Contains(body, []byte(`"type":"message"`)) {
			t.Fatal("restored proxy did not complete a message")
		}
		request(t, a, "POST", "/admin/api/refresh/resume", cfg.AdminToken, "", 200)
		synctest.Wait()
		value, err := a.store.GetMeta(t.Context(), "backup_snapshot")
		check(t, err)
		if a.SafeMode() || value != "" || mock.RefreshCount("user") != before+1 || a.refresher.Counts()["success"] != 1 {
			t.Fatal("resume did not clear snapshot and commit the due rotation")
		}
	})
}

func TestGracefulShutdownDrainsStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		upstream := newListener()
		events := mockupstream.DefaultStreamEvents("mock-model")
		server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			for i, event := range events {
				if i > 0 {
					select {
					case <-r.Context().Done():
						return
					case <-time.After(200 * time.Millisecond):
					}
				}
				if _, err := io.WriteString(w, event); err != nil {
					return
				}
				if http.NewResponseController(w).Flush() != nil {
					return
				}
			}
		})}
		go server.Serve(upstream)
		defer server.Close()
		cfg := testConfig(t)
		s, err := store.Open(cfg.DataDir)
		check(t, err)
		seedProxy(t, s, "http://upstream.test", refresh.TokenSet{Access: "access", Refresh: "refresh", Expires: time.Now().Add(8 * time.Hour)})
		check(t, s.Close())
		a := openApp(t, cfg)
		a.client.Transport.(*http.Transport).DialContext = upstream.dial
		listener := newListener()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- a.serve(ctx, listener) }()
		defer func() { cancel(); check(t, <-done) }()
		client := &http.Client{Transport: &http.Transport{DialContext: listener.dial, DisableKeepAlives: true}}
		req, err := http.NewRequest("POST", "http://app.test/v1/messages", strings.NewReader(`{"model":"alias","stream":true,"messages":[]}`))
		check(t, err)
		req.Header.Set("x-api-key", "member-key")
		resp, err := client.Do(req)
		check(t, err)
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("stream status = %d, want 200", resp.StatusCode)
		}
		time.Sleep(200 * time.Millisecond)
		cancel()
		synctest.Wait()
		select {
		case <-listener.closed:
		default:
			t.Fatal("shutdown did not close admission during stream")
		}
		body, err := io.ReadAll(resp.Body)
		check(t, err)
		if !bytes.HasSuffix(body, []byte(events[len(events)-1])) {
			t.Error("shutdown truncated message_stop")
		}
	})
}

func TestStartupReplaysGuardedCredentials(t *testing.T) {
	cfg := testConfig(t)
	s, err := store.Open(cfg.DataDir)
	check(t, err)
	v, err := vault.New(make([]byte, 32))
	check(t, err)
	for id, version := range map[string]int64{"behind": 1, "equal": 2, "ahead": 3} {
		cred := refresh.SealCred(v, id, "old-access", "old-refresh")
		check(t, s.InsertAccount(t.Context(), store.AccountRow{ID: id, Identity: id, State: "active", Cred: cred, CredVersion: version}))
	}
	check(t, s.InsertAccount(t.Context(), store.AccountRow{
		ID: "damaged", Identity: "damaged", State: "disabled", LastError: "operator disabled",
		Cred: []byte("bad ciphertext"), CredVersion: 1,
	}))
	check(t, s.PutSetting(t.Context(), "upstream", `{"client_id":"legacy"}`))
	check(t, s.Close())
	dir := filepath.Join(cfg.DataDir, "pending-creds")
	check(t, os.Mkdir(dir, 0700))
	for _, id := range []string{"behind", "equal", "ahead", "deleted"} {
		data, err := json.Marshal(map[string]any{"cred": refresh.SealCred(v, id, "new-access", "new-refresh"), "version": 2, "exp": int64(1800000000), "at": int64(1700000000)})
		check(t, err)
		check(t, os.WriteFile(filepath.Join(dir, id), data, 0600))
	}
	check(t, os.WriteFile(filepath.Join(dir, ".pending-orphan"), []byte("partial"), 0600))
	a := openApp(t, cfg)
	for _, id := range []string{"behind", "equal", "ahead"} {
		row, err := a.store.LoadAccount(t.Context(), id)
		check(t, err)
		_, rt, err := refresh.OpenCred(v, id, row.Cred)
		check(t, err)
		want, version := "old-refresh", int64(2)
		if id == "behind" {
			want = "new-refresh"
			if row.AccessExp != 1800000000 || row.RefreshedAt != 1700000000 {
				t.Error("replayed timestamps lost")
			}
		}
		if id == "ahead" {
			version = 3
		}
		mem, mv, ok := a.pool.Credentials(id)
		if !ok || rt != want || mem != want || mv != version || row.CredVersion != version {
			t.Errorf("%s loaded wrong credential generation", id)
		}
	}
	files, err := os.ReadDir(dir)
	check(t, err)
	if len(files) != 0 {
		t.Error("confirmed, deleted or temporary spills left behind")
	}
	bad, err := a.store.LoadAccount(t.Context(), "damaged")
	check(t, err)
	if bad.State != "disabled" || bad.LastError != "operator disabled" {
		t.Errorf("damaged account in database: state = %q, last error = %q", bad.State, bad.LastError)
	}
	if snap, ok := a.pool.Get("damaged"); !ok || snap.State != pool.NeedsLogin || snap.LastError != "凭据无法解密" {
		t.Error("pool did not mark the damaged account with the decryption error")
	}
	var up config.Upstream
	check(t, json.Unmarshal(request(t, a, "GET", "/admin/api/upstream", cfg.AdminToken, "", 200), &up))
	if up.ClientID != "legacy" || up.MessagesURL != config.DefaultUpstream().MessagesURL || up.QuotaCooldown != "1h" {
		t.Error("legacy upstream did not inherit missing defaults")
	}
}

func TestStartupSkipsRefreshForUndecryptableAccount(t *testing.T) {
	mock := mockupstream.New()
	defer mock.Close()
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig(t)
		cfg.RefreshLead = time.Minute
		s, err := store.Open(cfg.DataDir)
		check(t, err)
		now := time.Now()
		seedProxy(t, s, mock.URL, refresh.TokenSet{
			Access: "access", Refresh: mock.Issue("user"), Expires: now.Add(10 * time.Minute),
		})
		check(t, s.InsertAccount(t.Context(), store.AccountRow{
			ID: "damaged", Identity: "damaged", State: "cooling", LastError: "quota",
			CooldownUntil: now.Add(time.Hour).Unix(), AccessExp: now.Add(-time.Hour).Unix(),
			Cred: []byte("bad ciphertext"), CredVersion: 1,
		}))
		check(t, s.Close())
		a := openApp(t, cfg)
		a.client.Transport.(*http.Transport).DisableKeepAlives = true
		listener := newListener()
		start(t, func(ctx context.Context) error { return a.serve(ctx, listener) })

		time.Sleep(time.Minute) // Covers the entire scheduling jitter for expired accounts.
		synctest.Wait()
		if n := len(mock.Requests()); n != 0 {
			t.Errorf("token requests before healthy account was due = %d, want 0", n)
		}
		if snap, ok := a.pool.Get("damaged"); !ok || snap.State != pool.NeedsLogin || snap.LastError != "凭据无法解密" {
			t.Errorf("damaged account in pool: state = %s, last error = %q", snap.State, snap.LastError)
		}
		row, err := a.store.LoadAccount(t.Context(), "damaged")
		check(t, err)
		if row.State != "cooling" || row.LastError != "quota" || row.CooldownUntil != now.Add(time.Hour).Unix() {
			t.Error("startup changed the durable cooldown")
		}
		time.Sleep(9 * time.Minute)
		synctest.Wait()
		if n := mock.RefreshCount("user"); n != 1 {
			t.Errorf("scheduled refresh requests for healthy account = %d, want 1", n)
		}
	})
}

func TestMalformedSpillPreservedForRecovery(t *testing.T) {
	cfg := testConfig(t)
	s, err := store.Open(cfg.DataDir)
	check(t, err)
	check(t, s.InsertAccount(t.Context(), store.AccountRow{ID: "id", Identity: "user", State: "active", CredVersion: 1}))
	check(t, s.Close())
	path := filepath.Join(cfg.DataDir, "pending-creds", "id")
	check(t, os.Mkdir(filepath.Dir(path), 0700))
	check(t, os.WriteFile(path, []byte("{"), 0600))
	a, err := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err == nil {
		a.store.Close()
		t.Fatal("startup admitted refresh despite unreadable recovery file")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal("unverified spill was removed")
	}
	s, err = store.Open(cfg.DataDir)
	check(t, err)
	check(t, s.Close())
}

func TestScheduledBackupRetentionAndDailyPurge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig(t)
		cfg.BackupInterval, cfg.BackupKeep, cfg.UsageRetention = 8*time.Hour, 2, time.Hour
		cfg.BackupDir = t.TempDir()
		check(t, os.WriteFile(filepath.Join(cfg.BackupDir, "pool-manual.db"), nil, 0600))
		now := time.Now()
		s, err := store.Open(cfg.DataDir)
		check(t, err)
		for _, at := range []time.Time{now.Add(-2 * time.Hour), now, now.Add(24 * time.Hour)} {
			if !s.RecordUsage(store.UsageRecord{At: at.Unix()}) {
				t.Fatal("usage setup was dropped")
			}
		}
		check(t, s.Close()) // Commit the detail rows before startup.
		a := openApp(t, cfg)
		listener := newListener()
		stop := start(t, func(ctx context.Context) error { return a.serve(ctx, listener) })
		synctest.Wait()
		db, err := sql.Open("sqlite", filepath.Join(cfg.DataDir, "pool.db"))
		check(t, err)
		defer db.Close()
		var n int
		var at int64
		check(t, db.QueryRow("SELECT count(*), min(at) FROM usage").Scan(&n, &at))
		if n != 2 || at != now.Unix() {
			t.Errorf("usage rows at startup = %d, oldest = %d, want 2 and %d", n, at, now.Unix())
		}
		time.Sleep(24 * time.Hour)
		synctest.Wait()
		stop()
		files, err := os.ReadDir(cfg.BackupDir)
		check(t, err)
		var names []string
		for _, file := range files {
			names = append(names, file.Name())
		}
		want := []string{"pool-" + now.Add(16*time.Hour).UTC().Format("20060102-150405") + ".db", "pool-" + now.Add(24*time.Hour).UTC().Format("20060102-150405") + ".db", "pool-manual.db"}
		if !slices.Equal(names, want) {
			t.Errorf("backup files = %v, want %v", names, want)
		}
		check(t, db.QueryRow("SELECT count(*), coalesce(max(at),0) FROM usage").Scan(&n, &at))
		if n != 1 || at != now.Add(24*time.Hour).Unix() {
			t.Error("daily purge did not preserve only recent detail")
		}
	})
}

// Shutdown must keep the store open even when the HTTP request that started a
// rotation has gone away. Hold the token response until shutdown is in progress.
func TestShutdownWaitsForDetachedRotation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		upstream := newListener()
		tokenServer := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(entered)
			<-release
			_, _ = io.WriteString(w, `{"access_token":"next-a","refresh_token":"next-r","expires_in":28800}`)
		})}
		go tokenServer.Serve(upstream)
		defer tokenServer.Close()
		cfg := testConfig(t)
		s, err := store.Open(cfg.DataDir)
		check(t, err)
		seedProxy(t, s, "http://upstream.test", refresh.TokenSet{Access: "first-a", Refresh: "first-r", Expires: time.Now().Add(8 * time.Hour)})
		check(t, s.Close())
		a := openApp(t, cfg)
		a.client.Transport.(*http.Transport).DialContext = upstream.dial
		ctx, cancel := context.WithCancel(context.Background())
		listener := newListener()
		done := make(chan struct{})
		var runErr error
		go func() { runErr = a.serve(ctx, listener); close(done) }()
		waitCtx, abandon := context.WithCancel(context.Background())
		refreshDone := make(chan error, 1)
		go func() { refreshDone <- a.refresher.RefreshNow(waitCtx, "id") }()
		<-entered
		abandon()
		if err := <-refreshDone; err != context.Canceled {
			t.Errorf("caller wait returned %v", err)
		}
		cancel()
		synctest.Wait()
		select {
		case <-done:
			t.Error("Run returned before the in-flight rotation finished")
		default:
		}
		close(release)
		<-done
		check(t, runErr)
		reopened, err := store.Open(cfg.DataDir)
		check(t, err)
		defer reopened.Close()
		row, err := reopened.LoadAccount(t.Context(), "id")
		check(t, err)
		if row.CredVersion != 2 {
			t.Fatalf("shutdown left durable generation %d, want 2", row.CredVersion)
		}
	})
}

func TestManualRefreshRestoresRefresherLoginStateAfterRestart(t *testing.T) {
	mock := mockupstream.New()
	defer mock.Close()
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":"invalid_grant"}`)
	}))
	defer bad.Close()
	cfg := testConfig(t)
	a, err := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	check(t, err)
	up := config.DefaultUpstream()
	up.TokenURL = mock.URL + "/token"
	body, _ := json.Marshal(up)
	request(t, a, "PUT", "/admin/api/upstream", cfg.AdminToken, string(body), 200)
	importBody, _ := json.Marshal(map[string]string{"text": mock.Issue("recover")})
	var result []admin.ImportResult
	check(t, json.Unmarshal(request(t, a, "POST", "/admin/api/accounts/import", cfg.AdminToken, string(importBody), 200), &result))
	if len(result) != 1 || result[0].AccountID == "" {
		t.Fatal("import failed")
	}
	id := result[0].AccountID
	up.TokenURL = bad.URL
	body, _ = json.Marshal(up)
	request(t, a, "PUT", "/admin/api/upstream", cfg.AdminToken, string(body), 200)
	request(t, a, "POST", "/admin/api/accounts/"+id+"/refresh", cfg.AdminToken, "", 502)
	if snap, _ := a.pool.Get(id); snap.State != pool.NeedsLogin {
		t.Fatalf("state = %s", snap.State)
	}
	up.TokenURL = mock.URL + "/token"
	body, _ = json.Marshal(up)
	request(t, a, "PUT", "/admin/api/upstream", cfg.AdminToken, string(body), 200)
	request(t, a, "POST", "/admin/api/accounts/"+id+"/refresh", cfg.AdminToken, "", 200)
	if snap, _ := a.pool.Get(id); snap.State != pool.Active {
		t.Fatalf("state after refresh = %s", snap.State)
	}
	check(t, a.store.Close())
	a = openApp(t, cfg)
	if snap, _ := a.pool.Get(id); snap.State != pool.Active {
		t.Fatalf("state after restart = %s", snap.State)
	}
}

func TestEnablePreservesLoginFailureAcrossRestart(t *testing.T) {
	mock := mockupstream.New()
	defer mock.Close()
	cfg := testConfig(t)
	a, err := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	check(t, err)
	up := config.DefaultUpstream()
	up.TokenURL = mock.URL + "/token"
	body, _ := json.Marshal(up)
	request(t, a, "PUT", "/admin/api/upstream", cfg.AdminToken, string(body), 200)
	importBody, _ := json.Marshal(map[string]string{"text": mock.Issue("login-failure")})
	var result []admin.ImportResult
	check(t, json.Unmarshal(request(t, a, "POST", "/admin/api/accounts/import", cfg.AdminToken, string(importBody), 200), &result))
	id := result[0].AccountID
	reason := "login required"
	a.pool.MarkNeedsLogin(id, reason)
	state := "needs_login"
	check(t, a.store.PatchAccount(t.Context(), id, store.AccountPatch{State: &state, LastError: &reason}))
	request(t, a, "POST", "/admin/api/accounts/"+id+"/disable", cfg.AdminToken, "", 200)
	check(t, a.store.InsertAccount(t.Context(), store.AccountRow{ID: "damaged", Identity: "damaged", State: "disabled", Cred: []byte("invalid"), CredVersion: 1}))
	check(t, a.store.Close())
	a = openApp(t, cfg)
	request(t, a, "POST", "/admin/api/accounts/"+id+"/enable", cfg.AdminToken, "", 200)
	request(t, a, "POST", "/admin/api/accounts/damaged/disable", cfg.AdminToken, "", 200)
	request(t, a, "POST", "/admin/api/accounts/damaged/enable", cfg.AdminToken, "", 200)
	if snap, _ := a.pool.Get(id); snap.State != pool.NeedsLogin || snap.LastError != reason {
		t.Fatalf("login state = %+v", snap)
	}
	if snap, _ := a.pool.Get("damaged"); snap.State != pool.NeedsLogin {
		t.Fatalf("damaged state = %+v", snap)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if lease, err := a.pool.Acquire(ctx, "", nil); err == nil {
		lease.Release(0)
		t.Fatal("failed credentials were scheduled")
	}
}

func TestLegacyDisabledRefreshFailureRetainsLoginRequirement(t *testing.T) {
	mock := mockupstream.New()
	defer mock.Close()
	cfg := testConfig(t)
	s, err := store.Open(cfg.DataDir)
	check(t, err)
	v, err := vault.New(make([]byte, 32))
	check(t, err)
	for _, id := range []string{"enable", "refresh"} {
		check(t, s.InsertAccount(t.Context(), store.AccountRow{
			ID: id, Identity: id, State: "disabled", LastError: "刷新令牌已失效",
			Cred: refresh.SealCred(v, id, "access", mock.Issue(id)), CredVersion: 1,
			AccessExp: time.Now().Add(time.Hour).Unix(),
		}))
	}
	check(t, s.Close())
	a := openApp(t, cfg)
	up := config.DefaultUpstream()
	up.TokenURL = mock.URL + "/token"
	body, err := json.Marshal(up)
	check(t, err)
	request(t, a, "PUT", "/admin/api/upstream", cfg.AdminToken, string(body), 200)
	request(t, a, "POST", "/admin/api/accounts/enable/enable", cfg.AdminToken, "", 200)
	if snap, _ := a.pool.Get("enable"); snap.State != pool.NeedsLogin || snap.LastError != "刷新令牌已失效" {
		t.Fatalf("legacy failure after enable = %s, %q", snap.State, snap.LastError)
	}
	request(t, a, "POST", "/admin/api/accounts/refresh/refresh", cfg.AdminToken, "", 200)
	request(t, a, "POST", "/admin/api/accounts/refresh/enable", cfg.AdminToken, "", 200)
	if snap, _ := a.pool.Get("refresh"); snap.State != pool.Active {
		t.Fatalf("legacy failure after refresh and enable = %s", snap.State)
	}
}

func TestDisabledAccountLegacyReasonsAcrossRestart(t *testing.T) {
	for _, tc := range []struct {
		reason string
		want   pool.State
	}{
		{"upstream 401", pool.Active},
		{"upstream 403", pool.Active},
		{"账号已移出续期队列", pool.NeedsLogin},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			cfg := testConfig(t)
			s, err := store.Open(cfg.DataDir)
			check(t, err)
			v, err := vault.New(make([]byte, 32))
			check(t, err)
			check(t, s.InsertAccount(t.Context(), store.AccountRow{
				ID: "healthy", Identity: "healthy", State: "active", LastError: tc.reason,
				Cred: refresh.SealCred(v, "healthy", "access", "refresh"), CredVersion: 1,
				AccessExp: time.Now().Add(time.Hour).Unix(),
			}))
			check(t, s.Close())
			a := openApp(t, cfg)
			request(t, a, "POST", "/admin/api/accounts/healthy/disable", cfg.AdminToken, "", 200)
			check(t, a.pool.WaitStateChanges(t.Context()))
			row, err := a.store.LoadAccount(t.Context(), "healthy")
			check(t, err)
			if row.State != "disabled" || row.LastError != tc.reason {
				t.Fatalf("disabled state = %s, reason = %q", row.State, row.LastError)
			}
			check(t, a.store.Close())

			restarted := openApp(t, cfg)
			request(t, restarted, "POST", "/admin/api/accounts/healthy/enable", cfg.AdminToken, "", 200)
			snap, _ := restarted.pool.Get("healthy")
			if snap.State != tc.want {
				t.Fatalf("state after restart and enable = %s, want %s (reason %q)", snap.State, tc.want, snap.LastError)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			lease, err := restarted.pool.Acquire(ctx, "", nil)
			if err != nil {
				if tc.want == pool.Active {
					t.Fatalf("healthy account unavailable after restart and enable: %v", err)
				}
				return
			}
			defer lease.Release(0)
			if tc.want != pool.Active || lease.AccountID != "healthy" {
				t.Fatalf("unexpected lease after restart and enable for %q", tc.reason)
			}
		})
	}
}
