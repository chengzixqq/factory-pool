// Package app assembles the account pool and owns the lifetime of its workers.
package app

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"factorypool/internal/admin"
	"factorypool/internal/config"
	"factorypool/internal/metrics"
	"factorypool/internal/pool"
	"factorypool/internal/proxy"
	"factorypool/internal/refresh"
	"factorypool/internal/store"
	"factorypool/internal/vault"
)

type App struct {
	cfg       config.Config
	log       *slog.Logger
	store     *store.Store
	pool      *pool.Pool
	refresher *refresh.Refresher
	client    *http.Client
	handler   http.Handler
}

func New(cfg config.Config, log *slog.Logger) (_ *App, err error) {
	if log == nil {
		log = slog.Default()
	}
	s, err := store.Open(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, s.Close())
		}
	}()

	var key []byte
	if cfg.MasterKeyB64 == "" {
		key, err = vault.LoadOrCreateKey(filepath.Join(cfg.DataDir, "master.key"))
	} else {
		key, err = base64.StdEncoding.DecodeString(cfg.MasterKeyB64)
	}
	if err != nil {
		return nil, err
	}
	v, err := vault.New(key)
	clear(key)
	if err != nil {
		return nil, err
	}
	digest, err := adminDigest(cfg, log)
	if err != nil {
		return nil, err
	}
	cfg.AdminToken, cfg.MasterKeyB64 = "", ""

	ctx := context.Background()
	up, err := loadUpstream(ctx, s)
	if err != nil {
		return nil, err
	}
	var upstream atomic.Pointer[config.Upstream]
	setUpstream := func(u config.Upstream) { upstream.Store(&u) }
	currentUpstream := func() config.Upstream { return *upstream.Load() }
	setUpstream(up)
	rows, err := s.LoadModels(ctx)
	if err != nil {
		return nil, err
	}
	var models atomic.Pointer[proxy.ModelMap]
	setModels := func(rows []store.ModelRow) { models.Store(proxy.NewModelMap(rows)) }
	setModels(rows)
	memberRows, err := s.LoadMembers(ctx)
	if err != nil {
		return nil, err
	}
	members := proxy.NewMembers(memberRows)

	// Reconcile before constructing the in-memory generation or scheduling it.
	if err := replayPending(ctx, cfg.DataDir, s, v); err != nil {
		return nil, err
	}
	accounts, err := s.LoadAccounts(ctx)
	if err != nil {
		return nil, err
	}
	a := &App{cfg: cfg, log: log, store: s, client: proxy.NewUpstreamClient(cfg)}
	a.pool = pool.New(pool.Options{
		DefaultCap: cfg.AccountConcurrency, QueueWait: cfg.QueueWait, QueueMax: cfg.QueueMax,
		StickyTTL: cfg.StickyTTL, StickyMax: cfg.StickyMax, Seed: time.Now().UnixNano(),
		QuotaCooldown: func() time.Duration {
			d, _ := time.ParseDuration(currentUpstream().QuotaCooldown) // validated on publication
			return d
		},
		// The initial pool has no waiters. Admission starts after refresher wiring.
		OnNeedsRefresh: func(id string) { a.refresher.Urgent(id) },
		OnStateChange: func(snap pool.Snapshot) {
			var until int64
			if !snap.CooldownUntil.IsZero() {
				until = snap.CooldownUntil.Unix()
			}
			s.SetAccountStateAsync(snap.ID, snap.StoredState(), snap.LastError, until)
		},
	})
	refreshable := make([]bool, len(accounts))
	for i, row := range accounts {
		refreshable[i] = a.loadAccount(v, row)
	}
	snapshot, err := s.GetMeta(ctx, "backup_snapshot")
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, err
	}
	oauth := &refresh.OAuth{HTTP: a.client, Upstream: currentUpstream}
	a.refresher = refresh.New(oauth, a.pool, s, v, refresh.Options{
		Concurrency: cfg.RefreshConcurrency, Rate: cfg.RefreshRate, Lead: cfg.RefreshLead,
		DataDir: cfg.DataDir, Seed: time.Now().UnixNano(), Paused: snapshot == "1", Log: log,
	})
	for i, row := range accounts {
		if refreshable[i] {
			a.refresher.Schedule(row.ID, fromUnix(row.AccessExp))
		}
	}

	registry := metrics.NewRegistry()
	api := admin.New(admin.Deps{
		Store: s, Pool: a.pool, Refresher: a.refresher, OAuth: oauth, Vault: v,
		Members: members, Metrics: registry, AdminDigest: digest, Upstream: currentUpstream,
		SetUpstream: setUpstream, SetModels: setModels, HTTP: a.client, SafeMode: a.SafeMode,
		Resume: func() error {
			if err := s.SetMeta(context.Background(), "backup_snapshot", ""); err != nil {
				return err
			}
			a.refresher.Resume()
			return nil
		},
	}).Handler()
	mux := http.NewServeMux()
	mux.Handle("/v1/", proxy.NewHandler(proxy.Deps{
		Pool: a.pool, Members: members, Models: models.Load, Upstream: currentUpstream,
		Usage: s, HTTP: a.client, Cfg: cfg, Metrics: registry, Log: log,
	}))
	mux.Handle("/admin/api/", api)
	mux.Handle("/metrics", api)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	mux.Handle("/", admin.WebHandler())
	a.handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		mux.ServeHTTP(w, r)
	})
	return a, nil
}

func adminDigest(cfg config.Config, log *slog.Logger) (string, error) {
	if cfg.AdminToken != "" {
		return vault.Digest(cfg.AdminToken), nil
	}
	path := filepath.Join(cfg.DataDir, "admin.token")
	data, err := os.ReadFile(path)
	if err == nil {
		token := strings.TrimSpace(string(data))
		if token == "" {
			return "", errors.New("admin.token is empty")
		}
		return vault.Digest(token), nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	// The store lock excludes another startup. Rename only after a complete write.
	f, err := os.CreateTemp(cfg.DataDir, ".admin-token-*")
	if err != nil {
		return "", err
	}
	defer os.Remove(f.Name())
	token := rand.Text()
	_, err = f.WriteString(token + "\n")
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return "", err
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return "", err
	}
	log.Info("administrator token file created", "path", path)
	return vault.Digest(token), nil
}

func loadUpstream(ctx context.Context, s *store.Store) (config.Upstream, error) {
	up := config.DefaultUpstream()
	data, err := s.GetSetting(ctx, "upstream")
	if errors.Is(err, store.ErrNotFound) {
		encoded, err := json.Marshal(up)
		if err != nil {
			return up, err
		}
		return up, s.PutSetting(ctx, "upstream", string(encoded))
	}
	if err != nil {
		return up, err
	}
	if err := json.Unmarshal([]byte(data), &up); err != nil {
		return up, errors.New("invalid stored upstream JSON")
	}
	return up, up.Validate()
}

func fromUnix(seconds int64) time.Time {
	if seconds == 0 {
		return time.Time{}
	}
	return time.Unix(seconds, 0)
}

// loadAccount returns whether the credentials can be used for scheduled refresh.
func (a *App) loadAccount(v *vault.Vault, row store.AccountRow) bool {
	state := pool.Disabled // Unknown persisted states must not admit leases.
	switch row.State {
	case "active":
		state = pool.Active
	case "cooling":
		state = pool.Cooling
	case "needs_login":
		state = pool.NeedsLogin
	case "disabled_needs_login":
		state = pool.Disabled
	}
	access, token, err := refresh.OpenCred(v, row.ID, row.Cred)
	if err != nil {
		state, row.LastError = pool.NeedsLogin, "凭据无法解密"
	}
	legacyLogin := row.State == "disabled" && (pool.Snapshot{State: pool.NeedsLogin, LastError: row.LastError}).RefreshLoginRequired()
	if row.State == "disabled" && row.LastError == "账号已移出续期队列" {
		legacyLogin = true
	}
	a.pool.Upsert(pool.AccountInit{
		ID: row.ID, Name: row.Name, Identity: row.Identity, Cap: row.Concurrency, State: state,
		AccessToken: access, RefreshToken: token, CredVersion: row.CredVersion, AccessExp: fromUnix(row.AccessExp),
		LastError: row.LastError, DisabledNeedsLogin: row.State == "disabled_needs_login" || legacyLogin || err != nil, RefreshedAt: fromUnix(row.RefreshedAt), CooldownUntil: fromUnix(row.CooldownUntil),
	})
	return err == nil
}

func replayPending(ctx context.Context, dataDir string, s *store.Store, v *vault.Vault) error {
	dir := filepath.Join(dataDir, "pending-creds")
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			return errors.New("unexpected entry in pending-creds")
		}
		id := entry.Name()
		path := filepath.Join(dir, id)
		if !strings.HasPrefix(id, ".pending-") {
			if err := replayCredential(ctx, s, v, id, path); err != nil {
				return err
			}
		}
		if err := os.Remove(path); err != nil {
			return err
		}
	}
	return nil
}

func replayCredential(ctx context.Context, s *store.Store, v *vault.Vault, id, path string) error {
	row, err := s.LoadAccount(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	var record struct {
		Cred    []byte `json:"cred"`
		Version int64  `json:"version"`
		Exp     int64  `json:"exp"`
		At      int64  `json:"at"`
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if json.Unmarshal(data, &record) != nil || record.Version <= 0 {
		return errors.New("invalid pending credential record")
	}
	if row.CredVersion >= record.Version {
		return nil
	}
	if _, _, err := refresh.OpenCred(v, id, record.Cred); err != nil {
		return errors.New("cannot decrypt pending credential")
	}
	if err := s.SaveCred(ctx, id, record.Cred, record.Version, record.Exp, record.At); err != nil && !errors.Is(err, store.ErrNotFound) {
		return err
	}
	row, err = s.LoadAccount(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if row.CredVersion < record.Version {
		return errors.New("pending credential write unconfirmed")
	}
	return nil
}

func (a *App) Handler() http.Handler { return a.handler }
func (a *App) SafeMode() bool        { return a.refresher.Paused() }

// Run serves until ctx is canceled or the listener fails, then drains workers
// and closes the store. An App is run once.
func (a *App) Run(ctx context.Context) error {
	l, err := net.Listen("tcp", a.cfg.Listen)
	if err != nil {
		// Handler may already have admitted a manual rotation before Run.
		stopped, cancel := context.WithCancel(context.Background())
		cancel()
		a.refresher.Run(stopped)
		a.client.CloseIdleConnections()
		return errors.Join(err, a.store.Close())
	}
	// The only startup signal an operator gets: without it a restart leaves
	// an empty log and nothing confirms the pool actually loaded.
	s := a.pool.Stats()
	a.log.Info("listening",
		"addr", l.Addr().String(), "data_dir", a.cfg.DataDir, "safe_mode", a.SafeMode(),
		"active", s.Active, "cooling", s.Cooling, "needs_login", s.NeedsLogin, "disabled", s.Disabled)
	return a.serve(ctx, l)
}

func (a *App) serve(ctx context.Context, l net.Listener) error {
	workers, stop := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { a.pool.Run(workers) })
	wg.Go(func() { a.refresher.Run(workers) })
	wg.Go(func() { a.maintenance(workers) })
	// A forced Close cancels request contexts but does not wait for their
	// handlers. Detached imports can still be committing a consumed token.
	var connections sync.WaitGroup
	server := &http.Server{Handler: a.handler, ConnState: func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			connections.Add(1)
		case http.StateClosed, http.StateHijacked:
			connections.Done()
		}
	}}
	served := make(chan struct{})
	var serveErr error
	go func() {
		serveErr = server.Serve(l)
		close(served)
	}()
	select {
	case <-ctx.Done():
	case <-served:
	}
	grace, cancel := context.WithTimeout(context.Background(), a.cfg.ShutdownGrace)
	shutdownErr := server.Shutdown(grace)
	cancel()
	if shutdownErr != nil {
		shutdownErr = errors.Join(shutdownErr, server.Close())
	}
	stop()
	<-served // No new connection can enter the wait group.
	connections.Wait()
	wg.Wait()
	a.client.CloseIdleConnections()
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	return errors.Join(serveErr, shutdownErr, a.store.Close())
}

func (a *App) maintenance(ctx context.Context) {
	purgeUsage := func(now time.Time) {
		if _, err := a.store.PurgeUsage(ctx, now.Add(-a.cfg.UsageRetention).Unix()); err != nil && ctx.Err() == nil {
			a.log.Error("usage purge failed", "error", err)
		}
	}
	purgeUsage(time.Now())
	daily := time.NewTicker(24 * time.Hour)
	defer daily.Stop()
	var backup <-chan time.Time
	if a.cfg.BackupDir != "" {
		ticker := time.NewTicker(a.cfg.BackupInterval)
		defer ticker.Stop()
		backup = ticker.C
	}
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-daily.C:
			purgeUsage(now)
		case now := <-backup:
			if err := a.backup(ctx, now); err != nil && ctx.Err() == nil {
				a.log.Error("database backup or retention failed", "error", err)
			}
		}
	}
}

const backupLayout = "pool-20060102-150405.db"

func (a *App) backup(ctx context.Context, now time.Time) error {
	dir := a.cfg.BackupDir
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	if err := a.store.Backup(ctx, filepath.Join(dir, now.UTC().Format(backupLayout))); err != nil {
		return err
	}
	// ReadDir sorts chronologically for our fixed-width UTC timestamp names.
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var snapshots []string
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}
		if _, err := time.Parse(backupLayout, entry.Name()); err == nil {
			snapshots = append(snapshots, entry.Name())
		}
	}
	for _, name := range snapshots[:max(0, len(snapshots)-a.cfg.BackupKeep)] {
		if err := os.Remove(filepath.Join(dir, name)); err != nil {
			return fmt.Errorf("remove old backup: %w", err)
		}
	}
	return nil
}
