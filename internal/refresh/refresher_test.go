package refresh

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"factorypool/internal/config"
	"factorypool/internal/mockupstream"
	"factorypool/internal/pool"
	"factorypool/internal/store"
	"factorypool/internal/vault"
)

type fakeStore struct {
	mu          sync.Mutex
	rows        map[string]store.AccountRow
	beforeSave  func(context.Context, store.AccountRow) error
	beforePatch func(store.AccountPatch)
}

func (s *fakeStore) SaveCred(ctx context.Context, id string, blob []byte, version, exp, at int64) error {
	row := store.AccountRow{ID: id, Cred: blob, CredVersion: version, AccessExp: exp, RefreshedAt: at}
	if s.beforeSave != nil {
		if err := s.beforeSave(ctx, row); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	old, ok := s.rows[id]
	if !ok {
		return store.ErrNotFound
	}
	if old.CredVersion < version {
		row.State, row.LastError = old.State, old.LastError
		s.rows[id] = row
	}
	return nil
}

func (s *fakeStore) LoadAccount(ctx context.Context, id string) (store.AccountRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return store.AccountRow{}, err
	}
	row, ok := s.rows[id]
	if !ok {
		return store.AccountRow{}, store.ErrNotFound
	}
	return row, nil
}

func (s *fakeStore) LoadAccounts(ctx context.Context) ([]store.AccountRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var rows []store.AccountRow
	for _, row := range s.rows {
		rows = append(rows, row)
	}
	return rows, ctx.Err()
}

func (s *fakeStore) PatchAccount(ctx context.Context, id string, patch store.AccountPatch) error {
	if s.beforePatch != nil {
		s.beforePatch(patch)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	row, ok := s.rows[id]
	if !ok {
		return store.ErrNotFound
	}
	row.State, row.LastError = *patch.State, *patch.LastError
	s.rows[id] = row
	return ctx.Err()
}

func (s *fakeStore) RestoreRefreshLogin(ctx context.Context, id string, version int64, expectedState, expectedReason, newState string) (bool, error) {
	if s.beforePatch != nil {
		s.beforePatch(store.AccountPatch{State: &newState})
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	row, ok := s.rows[id]
	if !ok {
		return false, store.ErrNotFound
	}
	if row.CredVersion != version || row.State != expectedState || row.LastError != expectedReason {
		return false, nil
	}
	row.State, row.LastError = newState, ""
	s.rows[id] = row
	return true, nil
}

type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}
func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type fixture struct {
	m   *mockupstream.Server
	p   *pool.Pool
	v   *vault.Vault
	s   *fakeStore
	o   *OAuth
	r   *Refresher
	log logBuffer
}

func withFixture(t *testing.T, opt Options, test func(*testing.T, *fixture)) {
	t.Helper()
	// Keep the mock listener outside the bubble. All refresher timers, the
	// client and the test run inside it, with no persistent client sockets.
	m := mockupstream.New()
	defer m.Close()
	synctest.Test(t, func(t *testing.T) {
		f := &fixture{m: m, s: &fakeStore{rows: make(map[string]store.AccountRow)}}
		var err error
		f.v, err = vault.New(make([]byte, 32))
		if err != nil {
			t.Fatal(err)
		}
		if opt.DataDir == "" {
			opt.DataDir = t.TempDir()
		}
		opt.Now, opt.Seed = time.Now, 42
		opt.Log = slog.New(slog.NewTextHandler(&f.log, nil))
		f.p = pool.New(pool.Options{Now: time.Now, Seed: 42, OnNeedsRefresh: func(id string) { f.r.Urgent(id) }})
		f.o = &OAuth{HTTP: &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}, Upstream: func() config.Upstream { return config.Upstream{TokenURL: m.URL + "/token", TokenFormat: "json"} }, Now: time.Now}
		f.r = New(f.o, f.p, f.s, f.v, opt)
		test(t, f)
	})
}

func (f *fixture) add(id string, exp time.Time) string {
	rt := f.m.Issue(id)
	f.p.Upsert(pool.AccountInit{ID: id, Identity: id, State: pool.Active, AccessToken: "old access", RefreshToken: rt, AccessExp: exp, CredVersion: 1})
	f.s.mu.Lock()
	f.s.rows[id] = store.AccountRow{ID: id, State: "active", CredVersion: 1, Cred: SealCred(f.v, id, "old access", rt), AccessExp: exp.Unix()}
	f.s.mu.Unlock()
	return rt
}

func (f *fixture) run() (context.CancelFunc, <-chan struct{}) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); f.r.Run(ctx) }()
	synctest.Wait()
	return cancel, done
}

func access(t *testing.T, p *pool.Pool) string {
	t.Helper()
	l, err := p.Acquire(context.Background(), "", nil)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer l.Release(0)
	return l.AccessToken
}

func TestRefreshPersistsBeforeSwap(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		old := f.add("u1", time.Now().Add(time.Hour))
		var saved store.AccountRow
		f.s.beforeSave = func(ctx context.Context, row store.AccountRow) error {
			if access(t, f.p) != "old access" {
				t.Error("pool swapped before save")
			}
			saved = row
			return nil
		}
		if err := f.r.RefreshNow(t.Context(), "u1"); err != nil {
			t.Fatal(err)
		}
		a, r, err := OpenCred(f.v, "u1", saved.Cred)
		poolRT, ver, _ := f.p.Credentials("u1")
		if err != nil || a == "old access" || a != access(t, f.p) || r == old || r != poolRT || ver != 2 || saved.CredVersion != 2 || saved.RefreshedAt != time.Now().Unix() || saved.AccessExp != time.Now().Add(8*time.Hour).Unix() || f.m.RefreshCount("u1") != 1 {
			t.Fatal("rotation, saved version/timestamps or pool publication incorrect")
		}
	})
}

func TestPersistFailureKeepsNewTokenAndRetries(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		old := f.add("u1", time.Now().Add(time.Hour))
		var calls int
		var first store.AccountRow
		f.s.beforeSave = func(ctx context.Context, row store.AccountRow) error {
			calls++
			if calls == 1 {
				first = row
			}
			if !bytes.Equal(first.Cred, row.Cred) || first.CredVersion != row.CredVersion {
				t.Error("retry changed sealed credentials or version")
			}
			if calls <= 2 {
				return errors.New(old)
			}
			return nil
		}
		stop, done := f.run()
		defer func() { stop(); <-done }()
		_ = f.r.RefreshNow(t.Context(), "u1")
		if f.r.Unpersisted() != 1 || access(t, f.p) == "old access" || !strings.Contains(f.log.String(), "level=ERROR") || !strings.Contains(f.log.String(), "u1") || strings.Contains(f.log.String(), old) {
			t.Fatal("lost pending credentials or unsafe/missing error log")
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if calls != 2 || f.r.Unpersisted() != 1 {
			t.Fatal("first retry should still be pending")
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if calls != 3 || f.r.Unpersisted() != 0 || f.m.RefreshCount("u1") != 1 {
			t.Fatal("retry did not durably save without rotating again")
		}
	})
}

func assertLogin(t *testing.T, f *fixture, reason string) {
	t.Helper()
	snap, _ := f.p.Get("u1")
	rows, err := f.s.LoadAccounts(t.Context())
	if err != nil || len(rows) != 1 || snap.State != pool.NeedsLogin || snap.LastError != reason || rows[0].State != "needs_login" || rows[0].LastError != reason {
		t.Fatal("login state/reason not published and synchronously persisted")
	}
}

func TestInvalidGrantMarksNeedsLogin(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		old := f.add("u1", time.Now().Add(time.Hour))
		if _, err := f.o.Refresh(t.Context(), old); err != nil {
			t.Fatal(err)
		}
		if err := f.r.RefreshNow(t.Context(), "u1"); !errors.Is(err, ErrInvalidGrant) {
			t.Fatalf("unexpected refresh result: %v", err)
		}
		assertLogin(t, f, "刷新令牌已失效")
	})
}

func TestRefreshNowSkipsEmptyRefreshTokenWithoutOverwritingLoginReason(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		const id = "damaged"
		const reason = "凭据无法解密"
		expired := time.Now().Add(-time.Hour)
		f.p.Upsert(pool.AccountInit{
			ID: id, Identity: id, State: pool.NeedsLogin,
			AccessToken: "expired access", AccessExp: expired, LastError: reason,
		})
		f.s.mu.Lock()
		f.s.rows[id] = store.AccountRow{ID: id, Identity: id, State: "needs_login", LastError: reason, AccessExp: expired.Unix()}
		f.s.mu.Unlock()

		_ = f.r.RefreshNow(t.Context(), id)
		if len(f.m.Requests()) != 0 {
			t.Fatal("empty refresh token was sent to the upstream")
		}
		snap, ok := f.p.Get(id)
		if !ok || snap.LastError != reason {
			t.Fatalf("pool last error = %q, want %q", snap.LastError, reason)
		}
		row, err := f.s.LoadAccount(t.Context(), id)
		if err != nil || row.LastError != reason {
			t.Fatalf("stored last error = %q, want %q", row.LastError, reason)
		}
	})
}

func TestUncertainRotatedThenGrantFails(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now().Add(time.Hour))
		f.m.DropAfterRotate("u1", 1)
		start := time.Now()
		if err := f.r.RefreshNow(t.Context(), "u1"); !errors.Is(err, ErrInvalidGrant) {
			t.Fatalf("unexpected retry result: %v", err)
		}
		if time.Since(start) != 2*time.Second || f.m.RefreshCount("u1") != 2 || len(f.m.Requests()) != 2 {
			t.Fatal("uncertain result was not retried exactly once after two seconds")
		}
		assertLogin(t, f, "续期结果不确定，令牌已失效，请重新登录")
	})
}

type transportFunc func(*http.Request) (*http.Response, error)

func (fn transportFunc) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }

func TestUncertainRetrySucceeds(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now().Add(time.Hour))
		next := f.o.HTTP.Transport
		var n int
		f.o.HTTP.Transport = transportFunc(func(req *http.Request) (*http.Response, error) {
			n++
			if n == 1 {
				trace := httptrace.ContextClientTrace(req.Context())
				if trace != nil && trace.WroteRequest != nil {
					trace.WroteRequest(httptrace.WroteRequestInfo{})
				}
				req.Body.Close()
				return nil, syscall.ECONNRESET
			}
			return next.RoundTrip(req)
		})
		start := time.Now()
		if err := f.r.RefreshNow(t.Context(), "u1"); err != nil {
			t.Fatal(err)
		}
		snap, _ := f.p.Get("u1")
		if time.Since(start) != 2*time.Second || n != 2 || f.m.RefreshCount("u1") != 1 || snap.State != pool.Active || access(t, f.p) == "old access" {
			t.Fatal("retry before rotation did not recover account")
		}
	})
}

func TestSingleFlight(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now().Add(time.Hour))
		entered, release := make(chan struct{}), make(chan struct{})
		f.s.beforeSave = func(context.Context, store.AccountRow) error { close(entered); <-release; return nil }
		stop, done := f.run()
		defer func() { stop(); <-done }()
		results := make(chan error, 10)
		go func() { results <- f.r.RefreshNow(t.Context(), "u1") }()
		<-entered
		for range 9 {
			go func() { f.r.Urgent("u1"); results <- f.r.RefreshNow(t.Context(), "u1") }()
		}
		synctest.Wait()
		close(release)
		for range 10 {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		if f.m.RefreshCount("u1") != 1 || access(t, f.p) == "old access" {
			t.Fatal("concurrent callers did not share rotation")
		}
	})
}

func TestRateLimit(t *testing.T) {
	withFixture(t, Options{Rate: 10, Concurrency: 8}, func(t *testing.T, f *fixture) {
		for i := range 20 {
			id := fmt.Sprint(i)
			f.add(id, time.Now())
			f.r.Urgent(id)
		}
		start := time.Now()
		saves := make(chan time.Time, 20)
		f.s.beforeSave = func(context.Context, store.AccountRow) error { saves <- time.Now(); return nil }
		stop, done := f.run()
		defer func() { stop(); <-done }()
		var last time.Time
		for range 20 {
			last = <-saves
		}
		if elapsed := last.Sub(start); elapsed < 1200*time.Millisecond || elapsed > 2*time.Second {
			t.Fatalf("20 rotations took %v", elapsed)
		}
		for i := range 20 {
			if f.m.RefreshCount(fmt.Sprint(i)) != 1 {
				t.Fatal("missing rotation")
			}
		}
	})
}

func TestStartupSpread(t *testing.T) {
	withFixture(t, Options{Lead: time.Hour}, func(t *testing.T, f *fixture) {
		now := time.Now()
		bins := map[int]bool{}
		for i := range 1000 {
			id := fmt.Sprint(i)
			exp := now.Add(-time.Hour)
			f.add(id, exp)
			f.r.Schedule(id, exp)
			due := f.r.entries[id].due
			if due.Before(now) || !due.Before(now.Add(time.Minute)) {
				t.Fatal("startup deadline out of bounds")
			}
			bins[due.Second()] = true
		}
		if len(bins) < 50 || len(f.m.Requests()) != 0 {
			t.Fatal("startup did not spread accounts")
		}
		f.r.Schedule("near", now.Add(time.Hour))
		f.r.Schedule("normal", now.Add(10*time.Hour))
		near, normal := f.r.entries["near"].due, f.r.entries["normal"].due
		if near.Before(now) || !near.Before(now.Add(time.Minute)) || normal.Before(now.Add(8*time.Hour)) || normal.After(now.Add(9*time.Hour)) {
			t.Fatal("lead window or normal jitter incorrect")
		}
	})
}

func TestPausedThenResume(t *testing.T) {
	withFixture(t, Options{Paused: true}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now().Add(time.Hour))
		f.r.Schedule("u1", time.Now())
		f.r.Urgent("u1")
		stop, done := f.run()
		defer func() { stop(); <-done }()
		if err := f.r.RefreshNow(t.Context(), "u1"); err == nil {
			t.Fatal("manual rotation accepted while paused")
		}
		time.Sleep(500 * time.Millisecond)
		if !f.r.Paused() || f.m.RefreshCount("u1") != 0 {
			t.Fatal("rotation while paused")
		}
		f.r.Resume()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if f.r.Paused() || f.m.RefreshCount("u1") != 1 {
			t.Fatal("resume lost urgent work")
		}
	})
}

func TestShutdownWaitsPersist(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now().Add(time.Hour))
		entered := make(chan struct{})
		var saved atomic.Bool
		f.s.beforeSave = func(ctx context.Context, _ store.AccountRow) error {
			close(entered)
			time.Sleep(200 * time.Millisecond)
			if ctx.Err() != nil {
				t.Error("write inherited cancellation")
			}
			saved.Store(true)
			return ctx.Err()
		}
		stop, done := f.run()
		client, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		go func() { result <- f.r.RefreshNow(client, "u1") }()
		<-entered
		start := time.Now()
		cancel()
		stop()
		<-done
		if !saved.Load() || time.Since(start) < 200*time.Millisecond || access(t, f.p) == "old access" {
			t.Fatal("shutdown returned before commit and publication")
		}
		<-result
	})
}

func TestDeletedAccountRefreshNotPersisted(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now().Add(20*time.Hour))
		f.r.Schedule("u1", time.Now())
		f.s.beforeSave = func(context.Context, store.AccountRow) error { return store.ErrNotFound }
		_ = f.r.RefreshNow(t.Context(), "u1")
		if access(t, f.p) != "old access" || f.r.Unpersisted() != 0 {
			t.Fatal("deleted account was published or queued for write")
		}
		stop, done := f.run()
		defer func() { stop(); <-done }()
		time.Sleep(10 * time.Hour)
		if f.m.RefreshCount("u1") != 1 {
			t.Fatal("deleted account was rescheduled")
		}
	})
}

func TestSilentGuardKeepsDurableWinner(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now().Add(time.Hour))
		f.s.beforeSave = func(ctx context.Context, row store.AccountRow) error {
			f.s.mu.Lock()
			f.s.rows["u1"] = store.AccountRow{ID: "u1", Cred: SealCred(f.v, "u1", "imported access", "imported refresh"), CredVersion: 2, AccessExp: time.Now().Add(4 * time.Hour).Unix()}
			f.s.mu.Unlock()
			return nil
		}
		_ = f.r.RefreshNow(t.Context(), "u1")
		rt, version, _ := f.p.Credentials("u1")
		if rt != "imported refresh" || version != 2 || access(t, f.p) != "imported access" || f.r.Unpersisted() != 0 {
			t.Fatal("silent version rejection published losing refresh")
		}
	})
}

func TestTransientRetryBackoff(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now().Add(8*time.Hour))
		next := f.o.HTTP.Transport
		attempts := make(chan time.Time, 7)
		var count int
		f.o.HTTP.Transport = transportFunc(func(req *http.Request) (*http.Response, error) {
			count++
			attempts <- time.Now()
			if count <= 6 {
				req.Body.Close()
				return nil, errors.New("dial failed")
			}
			return next.RoundTrip(req)
		})
		stop, done := f.run()
		defer func() { stop(); <-done }()
		if err := f.r.RefreshNow(t.Context(), "u1"); err == nil {
			t.Fatal("expected transient error")
		}
		if access(t, f.p) != "old access" {
			t.Fatal("proactive failure revoked usable token")
		}
		last := <-attempts
		for i, d := range []time.Duration{1, 2, 4, 8, 15, 15} {
			time.Sleep(d * time.Minute)
			synctest.Wait()
			at := <-attempts
			if at.Sub(last) != d*time.Minute {
				t.Fatalf("retry %d missed %v minute deadline", i+1, d)
			}
			last = at
		}
		if f.m.RefreshCount("u1") != 1 || access(t, f.p) == "old access" {
			t.Fatal("retry never recovered")
		}
	})
}

func TestUrgentFailureRecoversAfterUpstreamRestored(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		old := f.add("u1", time.Now())
		start := time.Now()
		f.o.Upstream = func() config.Upstream {
			if time.Since(start) < 50*time.Minute {
				return config.Upstream{}
			}
			return config.Upstream{TokenURL: f.m.URL + "/token", TokenFormat: "json"}
		}
		stop, done := f.run()
		defer func() { stop(); <-done }()
		if _, err := f.p.Acquire(t.Context(), "", nil); !errors.Is(err, pool.ErrOverloaded) {
			t.Fatal("expired account unexpectedly usable")
		}
		time.Sleep(50 * time.Minute)
		synctest.Wait()
		snap, _ := f.p.Get("u1")
		rows, _ := f.s.LoadAccounts(t.Context())
		rt, version, _ := f.p.Credentials("u1")
		if snap.State != pool.Active || rows[0].State != "active" || rt != old || version != 1 {
			t.Error("temporary failure persisted a login requirement or consumed credentials")
		}
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		lease, err := f.p.Acquire(t.Context(), "", nil)
		if err != nil {
			t.Fatal("restored upstream did not make urgent account schedulable")
		}
		lease.Release(0)
		if f.m.RefreshCount("u1") != 1 {
			t.Fatal("urgent retry failed to recover")
		}
	})
}

func TestShutdownFinishesUrgentBackoff(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		old := f.add("u1", time.Now())
		f.o.Upstream = func() config.Upstream { return config.Upstream{} }
		stop, done := f.run()
		_, _ = f.p.Acquire(t.Context(), "", nil)
		synctest.Wait()
		stop()
		<-done
		snap, _ := f.p.Get("u1")
		rows, _ := f.s.LoadAccounts(t.Context())
		rt, version, _ := f.p.Credentials("u1")
		if snap.State != pool.Active || rows[0].State != "active" || snap.LastError != "" || rows[0].LastError != "" || rt != old || version != 1 {
			t.Fatal("shutdown persisted a login requirement for intact credentials")
		}
	})
}

func TestForgetKeepsUnconfirmedWrite(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now().Add(time.Hour))
		calls := 0
		f.s.beforeSave = func(context.Context, store.AccountRow) error {
			calls++
			if calls == 1 {
				f.p.Remove("u1")
				f.r.Forget("u1")
				return errors.New("disk temporarily unavailable")
			}
			return nil
		}
		_ = f.r.RefreshNow(t.Context(), "u1")
		if f.r.Unpersisted() != 1 {
			t.Fatal("memory removal discarded an unconfirmed durable rotation")
		}
		stop, done := f.run()
		stop()
		<-done
		rows, _ := f.s.LoadAccounts(t.Context())
		if calls != 2 || rows[0].CredVersion != 2 || f.r.Unpersisted() != 0 || f.m.RefreshCount("u1") != 1 {
			t.Fatal("shutdown failed to recover forgotten account's pending write")
		}
	})
}

func TestDeletedUrgentAccountCannotStayStale(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now())
		f.s.beforeSave = func(context.Context, store.AccountRow) error { return store.ErrNotFound }
		stop, done := f.run()
		defer func() { stop(); <-done }()
		_, _ = f.p.Acquire(t.Context(), "", nil)
		synctest.Wait()
		snap, _ := f.p.Get("u1")
		if snap.State != pool.NeedsLogin {
			t.Fatal("deleted row left a stale active account in memory")
		}
	})
}

func TestSQLiteGuardAndRestart(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		dir := t.TempDir()
		db, err := store.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		}()
		old := f.add("u1", time.Now().Add(time.Hour))
		// A competing version retained the old refresh token. Adopting that
		// row after rotation would persist an already consumed credential.
		row := store.AccountRow{ID: "u1", Identity: "u1", State: "active", Concurrency: 1, Cred: SealCred(f.v, "u1", "old access", old), CredVersion: 2, AccessExp: time.Now().Add(time.Hour).Unix()}
		if err := db.InsertAccount(t.Context(), row); err != nil {
			t.Fatal(err)
		}
		newRefresher := func() *Refresher { return New(f.o, f.p, db, f.v, Options{Now: time.Now, Seed: 42, DataDir: dir}) }
		f.r = newRefresher()
		if err := f.r.RefreshNow(t.Context(), "u1"); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		db, err = store.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := db.LoadAccounts(t.Context())
		if err != nil || len(rows) != 1 || rows[0].CredVersion != 3 {
			t.Fatal("SQLite guard did not preserve rotation across reopen")
		}
		a, rt, err := OpenCred(f.v, "u1", rows[0].Cred)
		if err != nil || rt == old || a != access(t, f.p) {
			t.Fatal("reopened store disagrees with published credential")
		}
		f.p = pool.New(pool.Options{Now: time.Now, Seed: 42})
		f.p.Upsert(pool.AccountInit{ID: "u1", AccessToken: a, RefreshToken: rt, AccessExp: time.Unix(rows[0].AccessExp, 0), CredVersion: rows[0].CredVersion})
		f.r = newRefresher()
		if err := f.r.RefreshNow(t.Context(), "u1"); err != nil || f.m.RefreshCount("u1") != 2 {
			t.Fatal("restarted account could not rotate")
		}
	})
}

func TestPendingGenerationCannotRotateAgain(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now().Add(time.Hour))
		first := true
		f.s.beforeSave = func(context.Context, store.AccountRow) error {
			if first {
				first = false
				return errors.New("temporary write failure")
			}
			return nil
		}
		stop, done := f.run()
		defer func() { stop(); <-done }()
		_ = f.r.RefreshNow(t.Context(), "u1")
		_ = f.r.RefreshNow(t.Context(), "u1")
		if f.r.Unpersisted() != 1 || f.m.RefreshCount("u1") != 1 {
			t.Fatal("rotated again before the previous generation was verified")
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if f.r.Unpersisted() != 0 {
			t.Fatal("pending generation failed to recover")
		}
	})
}

func TestEqualPoolVersionCannotHideDifferentCredential(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now().Add(time.Hour))
		f.s.beforeSave = func(ctx context.Context, row store.AccountRow) error {
			if row.CredVersion == 2 {
				f.p.UpdateToken("u1", "competing access", "competing refresh", time.Now().Add(time.Hour), 2)
			}
			return nil
		}
		if err := f.r.RefreshNow(t.Context(), "u1"); err != nil {
			t.Fatal(err)
		}
		rows, _ := f.s.LoadAccounts(t.Context())
		a, rt, err := OpenCred(f.v, "u1", rows[0].Cred)
		poolRT, version, _ := f.p.Credentials("u1")
		if err != nil || a != access(t, f.p) || rt != poolRT || version != rows[0].CredVersion || rt == "competing refresh" {
			t.Fatal("equal-version no-op hid a different pool credential")
		}
	})
}

func TestDisabledAccountStillReceivesRotation(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		old := f.add("u1", time.Now().Add(time.Hour))
		f.s.beforeSave = func(context.Context, store.AccountRow) error { f.p.SetDisabled("u1", true); return nil }
		if err := f.r.RefreshNow(t.Context(), "u1"); err != nil {
			t.Fatal(err)
		}
		rt, v, _ := f.p.Credentials("u1")
		snap, _ := f.p.Get("u1")
		if rt == old || v != 2 || snap.State != pool.Disabled {
			t.Fatal("disable raced with durable credential publication")
		}
	})
}

// This adapter deliberately exposes only point reads. A hidden full-table
// reader requirement would reject it before any token can be refreshed.
type singleAccountStore struct {
	source *fakeStore
	loads  int
}

func (s *singleAccountStore) SaveCred(ctx context.Context, id string, blob []byte, version, exp, at int64) error {
	return s.source.SaveCred(ctx, id, blob, version, exp, at)
}
func (s *singleAccountStore) LoadAccount(ctx context.Context, id string) (store.AccountRow, error) {
	s.loads++
	s.source.mu.Lock()
	defer s.source.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return store.AccountRow{}, err
	}
	row, ok := s.source.rows[id]
	if !ok {
		return store.AccountRow{}, store.ErrNotFound
	}
	return row, nil
}

func TestSingleAccountStoreVerifiesGuardedWrite(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		old := f.add("u1", time.Now().Add(time.Hour))
		s := &singleAccountStore{source: f.s}
		r := New(f.o, f.p, s, f.v, Options{Now: time.Now, Seed: 42, DataDir: f.r.opt.DataDir})
		if err := r.RefreshNow(t.Context(), "u1"); err != nil {
			t.Fatalf("single-row credential store rejected: %v", err)
		}
		rt, version, _ := f.p.Credentials("u1")
		if rt == old || version != 2 || s.loads != 1 {
			t.Fatal("rotation did not verify exactly one account")
		}
	})
}

func TestPendingDeletionTerminatesUrgentRetry(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now().Add(time.Hour))
		f.m.SetTokenTTL(40 * time.Second)
		var saves int
		f.s.beforeSave = func(context.Context, store.AccountRow) error {
			saves++
			if saves == 1 {
				return errors.New("write unavailable")
			}
			return store.ErrNotFound
		}
		_ = f.r.RefreshNow(t.Context(), "u1")
		if _, err := f.p.Acquire(t.Context(), "", nil); !errors.Is(err, pool.ErrOverloaded) {
			t.Fatal("short-lived account did not become stale")
		}
		stop, done := f.run()
		defer func() { stop(); <-done }()
		time.Sleep(5 * time.Second)
		synctest.Wait()
		snap, _ := f.p.Get("u1")
		if snap.State != pool.NeedsLogin || f.r.Unpersisted() != 0 || f.m.RefreshCount("u1") != 1 {
			t.Fatal("deletion during pending retry stranded a stale account")
		}
	})
}

func TestPendingGuardKeepsWinnerThroughAnotherWriteFailure(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now().Add(time.Hour))
		var calls atomic.Int32
		f.s.beforeSave = func(ctx context.Context, row store.AccountRow) error {
			switch calls.Add(1) {
			case 1:
				f.s.mu.Lock()
				f.s.rows["u1"] = store.AccountRow{ID: "u1", State: "active", Cred: SealCred(f.v, "u1", "winner access", "winner refresh"), CredVersion: 2, AccessExp: time.Now().Add(time.Hour).Unix()}
				f.s.mu.Unlock()
				return errors.New("commit not acknowledged")
			case 3:
				return errors.New("version advance unavailable")
			}
			return nil
		}
		stop, done := f.run()
		defer func() { stop(); <-done }()
		_ = f.r.RefreshNow(t.Context(), "u1")
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if f.r.Unpersisted() != 1 || access(t, f.p) != "winner access" {
			t.Fatal("retry reverted to a known losing credential")
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		rows, _ := f.s.LoadAccounts(t.Context())
		a, rt, err := OpenCred(f.v, "u1", rows[0].Cred)
		if err != nil || a != "winner access" || rt != "winner refresh" || rows[0].CredVersion != 3 || f.r.Unpersisted() != 0 || f.m.RefreshCount("u1") != 1 {
			t.Fatal("winner failed durable recovery")
		}
	})
}

func TestUrgentRotationBlockedWhenSpillAndSaveFail(t *testing.T) {
	file := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(file, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	withFixture(t, Options{DataDir: file}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now().Add(-time.Hour))
		f.add("u2", time.Now().Add(-time.Hour))
		f.r.Urgent("u1")
		f.r.Urgent("u2")
		f.s.beforeSave = func(context.Context, store.AccountRow) error { return errors.New("disk failed") }
		_ = f.r.RefreshNow(t.Context(), "u1")
		_ = f.r.RefreshNow(t.Context(), "u2")
		if f.m.RefreshCount("u1") != 1 || f.m.RefreshCount("u2") != 0 {
			t.Fatalf("refresh counts = %d, %d", f.m.RefreshCount("u1"), f.m.RefreshCount("u2"))
		}
		if f.r.Counts()["spill_failed"] == 0 {
			t.Fatal("spill failure not counted")
		}
	})
}

func TestUrgentRotationBlockedWhileUnspilledSaveInProgress(t *testing.T) {
	file := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(file, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	withFixture(t, Options{DataDir: file}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now().Add(-time.Hour))
		f.add("u2", time.Now().Add(-time.Hour))
		f.r.Urgent("u1")
		f.r.Urgent("u2")
		saving, release := make(chan struct{}), make(chan struct{})
		f.s.beforeSave = func(_ context.Context, row store.AccountRow) error {
			if row.ID == "u1" {
				close(saving)
				<-release
			}
			return errors.New("disk failed")
		}
		first := make(chan error, 1)
		go func() { first <- f.r.RefreshNow(t.Context(), "u1") }()
		<-saving
		_ = f.r.RefreshNow(t.Context(), "u2")
		count := f.m.RefreshCount("u2")
		close(release)
		<-first
		if count != 0 {
			t.Fatalf("second urgent refresh reached upstream %d times", count)
		}
	})
}

func TestRefreshRecoveryDoesNotOverwriteConcurrentDisable(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now().Add(time.Hour))
		f.r.markLogin("u1", "刷新令牌已失效")
		started, release := make(chan struct{}), make(chan struct{})
		f.s.beforePatch = func(patch store.AccountPatch) {
			if patch.State != nil && *patch.State == "active" {
				close(started)
				<-release
			}
		}
		done := make(chan error, 1)
		go func() { done <- f.r.RefreshNow(t.Context(), "u1") }()
		<-started
		f.p.SetDisabled("u1", true)
		state, reason := "disabled_needs_login", "刷新令牌已失效"
		if err := f.s.PatchAccount(t.Context(), "u1", store.AccountPatch{State: &state, LastError: &reason}); err != nil {
			t.Fatal(err)
		}
		close(release)
		<-done
		row, err := f.s.LoadAccount(t.Context(), "u1")
		snap, _ := f.p.Get("u1")
		if err != nil || row.State != snap.StoredState() {
			t.Fatalf("concurrent disable lost: stored=%s pool=%s", row.State, snap.StoredState())
		}
	})
}

func TestRefreshRecoveryWaitsForPriorStateNotification(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		oldStarted, allowOld, oldWritten, allowActive := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
		defer close(allowActive)
		f.p = pool.New(pool.Options{Now: time.Now, OnStateChange: func(s pool.Snapshot) {
			if s.State == pool.NeedsLogin {
				close(oldStarted)
				<-allowOld
				state, reason := s.StoredState(), s.LastError
				_ = f.s.PatchAccount(context.Background(), s.ID, store.AccountPatch{State: &state, LastError: &reason})
				close(oldWritten)
			} else if s.State == pool.Active {
				<-allowActive
			}
		}})
		f.r.p = f.p
		f.add("u1", time.Now().Add(time.Hour))
		f.r.markLogin("u1", "刷新令牌已失效")
		<-oldStarted
		done := make(chan error, 1)
		go func() { done <- f.r.RefreshNow(t.Context(), "u1") }()
		var result error
		finished := false
		select {
		case result = <-done:
			finished = true
		case <-time.After(100 * time.Millisecond):
		}
		close(allowOld)
		<-oldWritten
		if !finished {
			result = <-done
		}
		if result != nil {
			t.Fatalf("refresh failed: %v", result)
		}
		row, err := f.s.LoadAccount(t.Context(), "u1")
		if err != nil || row.State != "active" {
			t.Fatalf("prior notification overwrote recovered state: %s %v", row.State, err)
		}
	})
}
