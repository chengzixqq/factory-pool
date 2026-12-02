package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"factorypool/internal/pool"
	"factorypool/internal/refresh"
	"factorypool/internal/store"
	"factorypool/internal/vault"
)

func TestImportNewAccounts(t *testing.T) {
	f := newFixture(t, false)
	input := f.m.Issue("a") + "\n" + f.m.Issue("b") + "\n" + f.m.Issue("c")
	results := f.a.Import(t.Context(), input)
	if len(results) != 3 {
		t.Fatalf("got %d results, want 3", len(results))
	}
	if f.p.Stats().Active != 3 {
		t.Fatalf("active accounts = %d, want 3", f.p.Stats().Active)
	}
	rows, err := f.s.LoadAccounts(t.Context())
	if err != nil || len(rows) != 3 {
		t.Fatal("import did not persist all accounts")
	}
	for i, result := range results {
		if result.Error != "" || result.Line != i+1 || result.Replaced {
			t.Fatal("unexpected import result")
		}
	}
	validID := regexp.MustCompile(`^[0-9a-f]{32}$`)
	for _, row := range rows {
		if !validID.MatchString(row.ID) {
			t.Fatal("account ID must be 32 lowercase hexadecimal characters")
		}
		access, rt, err := refresh.OpenCred(f.v, row.ID, row.Cred)
		if err != nil || access == "" || rt == "" || row.CredVersion != 1 {
			t.Fatal("stored credential cannot be opened")
		}
		if bytes.Contains(row.Cred, []byte(rt)) || strings.Contains(input, rt) {
			t.Fatal("credential was not encrypted or rotated")
		}
		if f.m.RefreshCount(row.Identity) != 1 {
			t.Fatal("account was not refreshed exactly once")
		}
	}
	probes := 0
	for _, req := range f.m.Requests() {
		if req.Path == "/models" {
			probes++
			if req.Identity == "" {
				t.Fatal("probe did not use rotated access token")
			}
		}
	}
	if probes != 3 {
		t.Fatalf("models probe count = %d", probes)
	}
}

func TestImportDuplicateIdentityReplacesCred(t *testing.T) {
	f := newFixture(t, false)
	id := importOne(t, f, "same")
	before, err := f.s.LoadAccount(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	f.p.MarkNeedsLogin(id, "invalid_grant")
	state, reason := "needs_login", "invalid_grant"
	if err := f.s.PatchAccount(t.Context(), id, store.AccountPatch{State: &state, LastError: &reason}); err != nil {
		t.Fatal(err)
	}
	results := f.a.Import(t.Context(), f.m.Issue("same"))
	if len(results) != 1 || !results[0].Replaced || results[0].AccountID != id || results[0].Error != "" {
		t.Fatal("duplicate identity did not replace original account")
	}
	rows, err := f.s.LoadAccounts(t.Context())
	snap, ok := f.p.Get(id)
	_, version, _ := f.p.Credentials(id)
	if err != nil || len(rows) != 1 || !ok || snap.State != pool.Active || snap.LastError != "" || rows[0].State != "active" || rows[0].LastError != "" || rows[0].CredVersion != before.CredVersion+1 || version != rows[0].CredVersion {
		t.Fatal("re-import did not restore one account with a newer credential version")
	}
	if bytes.Equal(rows[0].Cred, before.Cred) {
		t.Fatal("re-import retained old sealed credentials")
	}
}

func TestImportInvalidTokenNotAdded(t *testing.T) {
	f := newFixture(t, false)
	token := f.m.Issue("once")
	results := f.a.Import(t.Context(), token)
	if len(results) != 1 || results[0].Error != "" {
		t.Fatal("first import failed")
	}
	results = f.a.Import(t.Context(), token)
	if len(results) != 1 || results[0].Error == "" || f.p.Stats().Active != 1 {
		t.Fatal("used refresh token was accepted or changed pool size")
	}
	if strings.Contains(results[0].Error, token) {
		t.Fatal("invalid token leaked in import error")
	}
	rows, err := f.s.LoadAccounts(t.Context())
	if err != nil || len(rows) != 1 {
		t.Fatal("invalid token added a database row")
	}
}

func TestImportProbeFailureKeepsAccountDisabled(t *testing.T) {
	f := newFixture(t, false)
	probe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(500)
		io.WriteString(w, "sensitive-upstream-body")
	}))
	defer probe.Close()
	up := *f.upstream.Load()
	up.ModelsURL = probe.URL
	f.upstream.Store(&up)
	results := f.a.Import(t.Context(), f.m.Issue("probe"))
	if len(results) != 1 || !strings.HasPrefix(results[0].Error, "验证失败: 500") || results[0].AccountID == "" {
		t.Fatal("failed probe must return error and retained account ID")
	}
	assertDisabledCredential(t, f, results[0].AccountID)
	// A disabled account still gets scheduled and can receive future rotations.
	if err := f.r.RefreshNow(t.Context(), results[0].AccountID); err != nil {
		t.Fatal("disabled account could not refresh")
	}
	if f.m.RefreshCount("probe") != 2 {
		t.Fatal("disabled account lost refresh token")
	}
	results = f.a.Import(t.Context(), f.m.Issue("probe"))
	if len(results) != 1 || !results[0].Replaced || results[0].Error == "" {
		t.Fatal("probe failure on re-import lost original identity")
	}
	assertDisabledCredential(t, f, results[0].AccountID)
}
func assertDisabledCredential(t *testing.T, f *fixture, id string) {
	t.Helper()
	row, err := f.s.LoadAccount(t.Context(), id)
	snap, ok := f.p.Get(id)
	if err != nil || !ok || row.State != "disabled" || snap.State != pool.Disabled || !strings.HasPrefix(row.LastError, "验证失败") || !strings.HasPrefix(snap.LastError, "验证失败") {
		t.Fatal("failed probe did not persist disabled account")
	}
	if _, rt, err := refresh.OpenCred(f.v, id, row.Cred); err != nil || rt == "" {
		t.Fatal("failed probe discarded rotated credential")
	}
}

func TestImportAuthJSON(t *testing.T) {
	f := newFixture(t, false)
	text, _ := json.Marshal(map[string]string{"access_token": "ignored-old-access", "refresh_token": f.m.Issue("auth"), "id": "user-controlled-id"})
	results := f.a.Import(t.Context(), string(text))
	if len(results) != 1 || results[0].Error != "" || results[0].AccountID == "user-controlled-id" {
		t.Fatal("auth.json format did not import using a generated ID")
	}
	if f.m.RefreshCount("auth") != 1 {
		t.Fatal("auth.json did not validate refresh token")
	}
}

func TestImportFormatsNamesAndLineNumbers(t *testing.T) {
	f := newFixture(t, false)
	up := *f.upstream.Load()
	up.ModelsURL = ""
	f.upstream.Store(&up)
	line, _ := json.Marshal(map[string]string{"refresh_token": f.m.Issue("named"), "name": "Chosen"})
	results := f.a.Import(t.Context(), "\n"+string(line)+"\n{broken}\n\n"+f.m.Issue("email"))
	if len(results) != 3 || results[0].Line != 2 || results[0].Name != "Chosen" || results[0].Error != "" || results[1].Line != 3 || results[1].Error == "" || results[2].Line != 5 || results[2].Name != "email@mock.test" {
		t.Fatal("JSON lines, blank lines, names or physical line numbers incorrect")
	}
	arr, _ := json.Marshal([]map[string]string{{"refresh_token": f.m.Issue("arr1")}, {"refresh_token": f.m.Issue("arr2"), "name": "Array"}})
	results = f.a.Import(t.Context(), string(arr))
	if len(results) != 2 || results[0].Line != 1 || results[1].Line != 2 || results[1].Name != "Array" || results[0].Error != "" || results[1].Error != "" {
		t.Fatal("JSON array import failed")
	}
	pretty, _ := json.MarshalIndent(map[string]string{"refresh_token": f.m.Issue("pretty"), "access_token": "unused"}, "", "  ")
	results = f.a.Import(t.Context(), string(pretty))
	if len(results) != 1 || results[0].Error != "" {
		t.Fatal("multiline auth.json import failed")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }
func response(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}

func TestImportFallbackIdentityAndName(t *testing.T) {
	f := newFixture(t, false)
	up := *f.upstream.Load()
	up.ModelsURL = ""
	f.upstream.Store(&up)
	f.d.OAuth.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return response(200, `{"access_token":"opaque-access","refresh_token":"rotated","expires_in":3600}`), nil
	})}
	const original = "opaque-original"
	results := f.a.Import(t.Context(), original)
	if len(results) != 1 || results[0].Error != "" {
		t.Fatal("opaque credentials rejected")
	}
	row, err := f.s.LoadAccount(t.Context(), results[0].AccountID)
	if err != nil || row.Identity != "fp:"+vault.Digest(original)[:16] || results[0].Name != "account-"+results[0].AccountID[:8] {
		t.Fatal("fallback identity or name incorrect")
	}
}

func TestImportBatchLimitBeforeRotation(t *testing.T) {
	f := newFixture(t, false)
	var calls atomic.Int64
	f.d.OAuth.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return response(400, `{"error":"invalid_grant"}`), nil
	})}
	results := f.a.Import(t.Context(), strings.Repeat("token\n", 501))
	if len(results) == 0 || results[0].Error == "" || calls.Load() != 0 {
		t.Fatal("oversized batch must be rejected before rotating any token")
	}
	empty := f.a.Import(t.Context(), "\n  \n")
	if len(empty) != 0 {
		t.Fatal("blank import should produce an empty result list")
	}
}

func TestImportConcurrencyBoundAndOrdering(t *testing.T) {
	f := newFixture(t, false)
	synctest.Test(t, func(t *testing.T) {
		var active, maxActive atomic.Int64
		entered := make(chan struct{}, 8)
		release := make(chan struct{})
		f.d.OAuth.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			n := active.Add(1)
			for {
				old := maxActive.Load()
				if n <= old || maxActive.CompareAndSwap(old, n) {
					break
				}
			}
			entered <- struct{}{}
			<-release
			active.Add(-1)
			return response(400, `{"error":"invalid_grant"}`), nil
		})}
		done := make(chan []ImportResult, 1)
		go func() { done <- f.a.Import(t.Context(), "a\nb\nc\nd\ne\nf\ng\nh") }()
		synctest.Wait()
		if len(entered) != 4 {
			close(release)
			<-done
			t.Fatalf("concurrent rotations = %d, want 4", len(entered))
		}
		close(release)
		results := <-done
		if maxActive.Load() != 4 || len(results) != 8 {
			t.Fatal("worker bound or result count incorrect")
		}
		for i, result := range results {
			if result.Line != i+1 || result.Error == "" {
				t.Fatal("parallel import lost stable ordering or failure result")
			}
		}
	})
}

func TestImportConcurrentIdentityRemainsUnique(t *testing.T) {
	f := newFixture(t, false)
	tokens := []string{f.m.Issue("collision"), f.m.Issue("collision"), f.m.Issue("collision")}
	var wg sync.WaitGroup
	results := make([][]ImportResult, 3)
	for i := range tokens {
		wg.Go(func() { results[i] = f.a.Import(t.Context(), tokens[i]) })
	}
	wg.Wait()
	replacements := 0
	for _, batch := range results {
		if len(batch) != 1 || batch[0].Error != "" {
			t.Fatal("concurrent import failed")
		}
		if batch[0].Replaced {
			replacements++
		}
	}
	rows, err := f.s.LoadAccounts(t.Context())
	if err != nil || len(rows) != 1 || f.p.Stats().Active != 1 || replacements != 2 || rows[0].CredVersion != 3 {
		t.Fatal("concurrent same identity created duplicates or lost a generation")
	}
}

// This adapter observes the actual spill on the real refresher's SaveCred entry.
// A rejected pendingPath or an unsafe generated ID makes the file assertion fail.
type spillObserver struct {
	path     string
	observed bool
}

func (s *spillObserver) SaveCred(ctx context.Context, id string, blob []byte, version, exp, at int64) error {
	data, err := os.ReadFile(filepath.Join(s.path, "pending-creds", id))
	var record struct {
		Cred    []byte
		Version int64
	}
	s.observed = err == nil && json.Unmarshal(data, &record) == nil && bytes.Equal(record.Cred, blob) && record.Version == version
	return errors.New("persistence unavailable")
}
func (s *spillObserver) LoadAccount(context.Context, string) (store.AccountRow, error) {
	return store.AccountRow{}, store.ErrNotFound
}

func TestGeneratedIDAcceptedByPendingPath(t *testing.T) {
	f := newFixture(t, false)
	id := newID()
	if !regexp.MustCompile(`^[0-9a-f]{32}$`).MatchString(id) {
		t.Fatal("generated ID must be 32 lowercase hexadecimal characters")
	}
	seen := map[string]bool{id: true}
	for range 1000 {
		next := newID()
		if seen[next] || !regexp.MustCompile(`^[0-9a-f]{32}$`).MatchString(next) {
			t.Fatal("ID collision or invalid ID")
		}
		seen[next] = true
	}
	f.p.Upsert(pool.AccountInit{ID: id, Identity: "path", State: pool.Active, AccessToken: "old", RefreshToken: f.m.Issue("path"), AccessExp: time.Now().Add(time.Hour), CredVersion: 1})
	observer := &spillObserver{path: t.TempDir()}
	r := refresh.New(f.d.OAuth, f.p, observer, f.v, refresh.Options{DataDir: observer.path, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err := r.RefreshNow(t.Context(), id); err == nil || !observer.observed {
		t.Fatal("generated ID did not pass real refresh.pendingPath spill validation")
	}
}

// The first SaveCred performs an intervening rotation, then returns the real
// SQLite guard's nil rejection for the importer's stale version.
type racingStore struct {
	*store.Store
	p      *pool.Pool
	winner store.AccountRow
	once   sync.Once
}

func (s *racingStore) SaveCred(ctx context.Context, id string, blob []byte, version, exp, at int64) error {
	var err error
	s.once.Do(func() {
		err = s.Store.SaveCred(ctx, id, s.winner.Cred, s.winner.CredVersion, s.winner.AccessExp, s.winner.RefreshedAt)
		s.p.UpdateToken(id, "racing-access", "racing-refresh", time.Unix(s.winner.AccessExp, 0), s.winner.CredVersion)
	})
	if err != nil {
		return err
	}
	return s.Store.SaveCred(ctx, id, blob, version, exp, at)
}
func TestImportSaveVerifiesSilentVersionGuard(t *testing.T) {
	f := newFixture(t, false)
	id := importOne(t, f, "guard")
	row, err := f.s.LoadAccount(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	desired := row
	desired.Cred = refresh.SealCred(f.v, id, "import-access", "import-refresh")
	competitor := row
	competitor.Cred = refresh.SealCred(f.v, id, "racing-access", "racing-refresh")
	competitor.CredVersion = 2
	s := &racingStore{Store: f.s, p: f.p, winner: competitor}
	saved, err := saveImportedCred(t.Context(), s, f.p, f.v, desired)
	if err != nil || saved.CredVersion != 3 || !bytes.Equal(saved.Cred, desired.Cred) {
		t.Fatal("silent guard rejection was mistaken for successful import persistence")
	}
	durable, err := f.s.LoadAccount(t.Context(), id)
	if err != nil || durable.CredVersion != 3 || !bytes.Equal(durable.Cred, desired.Cred) {
		t.Fatal("import credential was lost to in-flight rotation")
	}
}

func TestImportPublicationPreservesNewerDurableGeneration(t *testing.T) {
	f := newFixture(t, false)
	id := importOne(t, f, "publication")
	row, err := f.s.LoadAccount(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	imported := pool.AccountInit{ID: id, Identity: row.Identity, Name: row.Name, State: pool.Active, AccessToken: "imported-access", RefreshToken: "imported-refresh", AccessExp: time.Now().Add(time.Hour), CredVersion: 2}
	winnerExp := time.Now().Add(2 * time.Hour).Truncate(time.Second)
	if err := f.s.SaveCred(t.Context(), id, refresh.SealCred(f.v, id, "winner-access", "winner-refresh"), 3, winnerExp.Unix(), time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	// A refresher adopted and rotated the imported pair before its publication.
	f.p.UpdateToken(id, "winner-access", "winner-refresh", winnerExp, 3)
	exp, err := publishImportedCred(t.Context(), f.s, f.p, f.v, imported)
	token, version, _ := f.p.Credentials(id)
	if err != nil || version != 3 || token != "winner-refresh" || !exp.Equal(winnerExp) {
		t.Fatal("import publication did not retain the verified durable winner's version")
	}
}

func TestImportPublicationPendingWindow(t *testing.T) {
	f := newFixture(t, false)
	id := importOne(t, f, "pending-window")
	row, err := f.s.LoadAccount(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	access, token, err := refresh.OpenCred(f.v, id, row.Cred)
	if err != nil {
		t.Fatal(err)
	}
	ts, err := f.d.OAuth.Refresh(t.Context(), f.m.Issue("pending-window"))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.s.SaveCred(t.Context(), id, refresh.SealCred(f.v, id, ts.Access, ts.Refresh), 2, ts.Expires.Unix(), time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	observer := &spillObserver{path: t.TempDir()}
	synctest.Test(t, func(t *testing.T) {
		now := time.Now()
		var armed atomic.Bool
		entered, release := make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		p := pool.New(pool.Options{DefaultCap: 2, Now: func() time.Time {
			if armed.CompareAndSwap(true, false) {
				close(entered)
				<-release
			}
			return now
		}})
		init := pool.AccountInit{ID: id, Name: "window", Identity: "pending-window", State: pool.Active, AccessToken: access, RefreshToken: token, AccessExp: time.Unix(row.AccessExp, 0), CredVersion: 1}
		p.Upsert(init)
		init.AccessToken, init.RefreshToken, init.AccessExp, init.CredVersion = ts.Access, ts.Refresh, ts.Expires, 2
		armed.Store(true)
		done := make(chan error, 1)
		go func() {
			_, err := publishImportedCred(t.Context(), f.s, p, f.v, init)
			done <- err
		}()
		<-entered // Publication has observed v1 and has yet to lock Upsert.
		p.UpdateToken(id, ts.Access, ts.Refresh, ts.Expires, 2)
		oauth := *f.d.OAuth
		oauth.HTTP = &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
		r := refresh.New(&oauth, p, observer, f.v, refresh.Options{DataDir: observer.path, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
		if err := r.RefreshNow(t.Context(), id); err == nil || !observer.observed || r.Unpersisted() != 1 {
			t.Fatal("rotation did not publish a sealed pending generation")
		}
		pendingToken, pendingVersion, _ := p.Credentials(id)
		if pendingVersion != 3 || pendingToken == ts.Refresh {
			t.Fatal("refresher did not publish pending v3")
		}
		unblock()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		finalToken, finalVersion, _ := p.Credentials(id)
		if finalVersion != 3 || finalToken != pendingToken {
			t.Fatal("import Upsert rolled the live pool back over a pending generation")
		}
		init.Name = "renamed during pending persistence"
		if _, err := publishImportedCred(t.Context(), f.s, p, f.v, init); err != nil {
			t.Fatal("existing pending generation prevented metadata publication")
		}
		snapshot, _ := p.Get(id)
		finalToken, finalVersion, _ = p.Credentials(id)
		if snapshot.Name != init.Name || finalVersion != 3 || finalToken != pendingToken {
			t.Fatal("publication with an existing pending generation lost credentials or metadata")
		}
		durable, err := f.s.LoadAccount(t.Context(), id)
		if err != nil || durable.CredVersion != 2 {
			t.Fatal("publication invented a higher version for older durable credentials")
		}
	})
}

func TestReimportWhileOldRotationInFlight(t *testing.T) {
	f := newFixture(t, false)
	id := importOne(t, f, "inflight")
	old, _, _ := f.p.Credentials(id)
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	f.d.OAuth.HTTP = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		req.Body = io.NopCloser(bytes.NewReader(body))
		var fields map[string]string
		if json.Unmarshal(body, &fields) == nil && fields["refresh_token"] == old {
			close(entered)
			<-release
		}
		return http.DefaultTransport.RoundTrip(req)
	})}
	done := make(chan error, 1)
	go func() { done <- f.r.RefreshNow(t.Context(), id) }()
	<-entered
	results := f.a.Import(t.Context(), f.m.Issue("inflight"))
	if len(results) != 1 || !results[0].Replaced || results[0].Error != "" {
		t.Fatal("re-import failed during old rotation")
	}
	unblock()
	if err := <-done; err != nil {
		t.Fatal("old rotation failed to reconcile durable winner")
	}
	row, err := f.s.LoadAccount(t.Context(), id)
	_, rt, openErr := refresh.OpenCred(f.v, id, row.Cred)
	poolToken, version, ok := f.p.Credentials(id)
	snap, _ := f.p.Get(id)
	if err != nil || openErr != nil || !ok || poolToken != rt || version != row.CredVersion || snap.State != pool.Active {
		t.Fatal("old rotation overwrote imported credential or login state")
	}
}

func TestImportProbeTransportFailureAndCancellationRetainCredentials(t *testing.T) {
	for _, cancelProbe := range []bool{false, true} {
		t.Run(map[bool]string{false: "transport", true: "canceled"}[cancelProbe], func(t *testing.T) {
			f := newFixture(t, false)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			f.d.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if cancelProbe {
					cancel()
				}
				return nil, errors.New("do not leak request credentials")
			})}
			f.a = New(f.d)
			results := f.a.Import(ctx, f.m.Issue("probe-transport"))
			if len(results) != 1 || results[0].Error == "" || strings.Contains(results[0].Error, "do not leak") || results[0].AccountID == "" {
				t.Fatal("probe error leaked raw error or lost account")
			}
			assertDisabledCredential(t, f, results[0].AccountID)
		})
	}
}
