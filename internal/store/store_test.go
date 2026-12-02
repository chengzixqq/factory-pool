package store

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newTestStore(t *testing.T) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("Open(): %v", err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close(): %v", err)
		}
	})
	return s, dir
}

func independentDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("sql.Open(): %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("closing independent DB: %v", err)
		}
	})
	return db
}

func insertTestAccount(t *testing.T, s *Store) AccountRow {
	t.Helper()
	row := AccountRow{
		ID: "acc-1", Name: "account", Identity: "identity-1", State: "ready",
		Concurrency: 2, Cred: []byte{0x81, 0x82}, CredVersion: 1,
		AccessExp: 100, RefreshedAt: 50, CreatedAt: 10,
	}
	if err := s.InsertAccount(context.Background(), row); err != nil {
		t.Fatalf("InsertAccount(): %v", err)
	}
	return row
}

func TestOpenTwiceSameDirFails(t *testing.T) {
	s, dir := newTestStore(t)
	second, err := Open(dir)
	if second != nil {
		second.Close()
	}
	if !errors.Is(err, ErrLocked) {
		t.Fatalf("second Open() error = %v, want ErrLocked", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("Open() after releasing the lock: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSaveCredDurableOnReturn(t *testing.T) {
	s, dir := newTestStore(t)
	insertTestAccount(t, s)
	cred := []byte{0x91, 0x92, 0x93}
	if err := s.SaveCred(context.Background(), "acc-1", cred, 2, 200, 150); err != nil {
		t.Fatalf("SaveCred(): %v", err)
	}
	db := independentDB(t, filepath.Join(dir, "pool.db"))
	var gotCred []byte
	var version, accessExp, refreshedAt int64
	err := db.QueryRow(`SELECT cred, cred_version, access_exp, refreshed_at FROM accounts WHERE id = 'acc-1'`).
		Scan(&gotCred, &version, &accessExp, &refreshedAt)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotCred, cred) || version != 2 || accessExp != 200 || refreshedAt != 150 {
		t.Fatal("independent connection did not observe the committed credential update")
	}
}

func TestSaveCredRejectsOlderVersion(t *testing.T) {
	s, _ := newTestStore(t)
	insertTestAccount(t, s)
	ctx := context.Background()
	for _, version := range []int64{3, 2, 3} {
		if err := s.SaveCred(ctx, "acc-1", []byte{byte(version)}, version, version*100, version*10); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := s.LoadAccounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].CredVersion != 3 || !bytes.Equal(rows[0].Cred, []byte{3}) || rows[0].AccessExp != 300 || rows[0].RefreshedAt != 30 {
		t.Fatal("an older credential update replaced version 3")
	}
	if err := s.SaveCred(ctx, "acc-1", []byte{0xff}, 3, 999, 999); err != nil {
		t.Fatal(err)
	}
	rows, err = s.LoadAccounts(ctx)
	if err != nil || len(rows) != 1 || !bytes.Equal(rows[0].Cred, []byte{3}) || rows[0].AccessExp != 300 {
		t.Fatalf("an equal version changed credentials, error = %v", err)
	}
}

func TestSaveCredDeletedAccount(t *testing.T) {
	s, _ := newTestStore(t)
	insertTestAccount(t, s)
	ctx := context.Background()
	if err := s.DeleteAccount(ctx, "acc-1"); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveCred(ctx, "acc-1", []byte{0x91}, 2, 200, 150); !errors.Is(err, ErrNotFound) {
		t.Fatalf("SaveCred() after deletion = %v, want ErrNotFound", err)
	}
}

func TestSaveCredSurvivesAsyncWriteFailure(t *testing.T) {
	s, dir := newTestStore(t)
	insertTestAccount(t, s)
	ctx := context.Background()
	for index := range 2 {
		if !s.RecordUsage(UsageRecord{At: 1796083200, Status: "ok", Input: 11, Output: 7}) {
			t.Fatal("usage was dropped")
		}
		if index == 0 {
			s.enqueueAsync(func(tx *sql.Tx) error {
				if _, err := tx.Exec(`INSERT INTO settings(k, v) VALUES ('failed_async', 'rollback')`); err != nil {
					return err
				}
				return errors.New("persistent async write failure")
			})
		}
	}
	cred := []byte{0x91, 0x92, 0x93}
	if err := s.SaveCred(ctx, "acc-1", cred, 2, 200, 150); err != nil {
		t.Errorf("SaveCred() after an unrelated async failure: %v", err)
	}
	db := independentDB(t, filepath.Join(dir, "pool.db"))
	var gotCred []byte
	var version, accessExp, refreshedAt int64
	if err := db.QueryRow(`SELECT cred, cred_version, access_exp, refreshed_at FROM accounts WHERE id = 'acc-1'`).
		Scan(&gotCred, &version, &accessExp, &refreshedAt); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotCred, cred) || version != 2 || accessExp != 200 || refreshedAt != 150 {
		t.Error("credential update was not committed after an unrelated async failure")
	}
	var count, requests, input, output int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM usage`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT COALESCE(SUM(requests), 0), COALESCE(SUM(input), 0), COALESCE(SUM(output), 0) FROM usage_daily`).
		Scan(&requests, &input, &output); err != nil {
		t.Fatal(err)
	}
	if count != 2 || requests != 2 || input != 22 || output != 14 {
		t.Errorf("healthy usage after async failure = %d/%d/%d/%d, want 2/2/22/14", count, requests, input, output)
	}
	if _, err := s.GetSetting(ctx, "failed_async"); !errors.Is(err, ErrNotFound) {
		t.Errorf("failed async transaction was not rolled back, error = %v", err)
	}
	if err := s.SaveCred(ctx, "missing", cred, 2, 200, 150); !errors.Is(err, ErrNotFound) {
		t.Errorf("SaveCred() for a missing account = %v, want ErrNotFound", err)
	}
	if got := s.asyncFailed.Load(); got != 1 {
		t.Errorf("failed async writes = %d, want 1", got)
	}
}

func TestUsageBatchingAndDaily(t *testing.T) {
	s, dir := newTestStore(t)
	for range 1000 {
		if !s.RecordUsage(UsageRecord{
			At: 1796083200, MemberID: "mem-1", AccountID: "acc-1", Model: "model-1",
			Status: "ok", HTTPStatus: 200, Input: 11, Output: 7,
			CacheRead: 3, CacheWrite: 2, DurationMS: 50,
		}) {
			t.Fatal("RecordUsage() dropped a record with available queue capacity")
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	db := independentDB(t, filepath.Join(dir, "pool.db"))
	var count, requests, input, output, cacheRead, cacheWrite int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM usage`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT SUM(requests), SUM(input), SUM(output), SUM(cache_read), SUM(cache_write) FROM usage_daily`).
		Scan(&requests, &input, &output, &cacheRead, &cacheWrite); err != nil {
		t.Fatal(err)
	}
	if count != 1000 || requests != 1000 || input != 11000 || output != 7000 || cacheRead != 3000 || cacheWrite != 2000 {
		t.Fatalf("persisted counts = %d/%d/%d/%d/%d/%d", count, requests, input, output, cacheRead, cacheWrite)
	}
}

func TestBackupMarksSnapshotOnly(t *testing.T) {
	s, dir := newTestStore(t)
	insertTestAccount(t, s)
	path := filepath.Join(dir, "snapshot's.db")
	for attempt := range 2 {
		if attempt == 1 {
			if err := os.WriteFile(path+".tmp", []byte("incomplete snapshot"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Backup(context.Background(), path); err != nil {
			t.Fatalf("Backup(): %v", err)
		}
	}
	db := independentDB(t, path)
	var marker string
	if err := db.QueryRow(`SELECT v FROM meta WHERE k = 'backup_snapshot'`).Scan(&marker); err != nil {
		t.Fatal(err)
	}
	if marker != "1" {
		t.Fatalf("snapshot marker = %q, want 1", marker)
	}
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM accounts`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("snapshot account count = %d, error = %v", count, err)
	}
	if _, err := s.GetMeta(context.Background(), "backup_snapshot"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("source snapshot marker error = %v, want ErrNotFound", err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("snapshot permission check failed, error = %v", err)
	}
}

func TestDBFilePerm(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "new", "data")
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("Open() with a missing data directory: %v", err)
	}
	defer s.Close()
	for _, item := range []struct {
		path string
		perm os.FileMode
	}{
		{dir, 0o700},
		{filepath.Join(dir, "pool.db"), 0o600},
	} {
		info, err := os.Stat(item.path)
		if err != nil {
			t.Fatal(err)
		}
		if got := info.Mode().Perm(); got != item.perm {
			t.Errorf("%s permission = %04o, want %04o", item.path, got, item.perm)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(dir, "pool.db"), 0o644); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	info, err := os.Stat(filepath.Join(dir, "pool.db"))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("reopened DB permission check failed, error = %v", err)
	}
}

func TestAccountAndMemberCRUD(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()
	account := insertTestAccount(t, s)
	accounts, err := s.LoadAccounts(ctx)
	if err != nil || !reflect.DeepEqual(accounts, []AccountRow{account}) {
		t.Fatalf("account roundtrip differs, error = %v", err)
	}
	duplicate := account
	duplicate.ID = "acc-2"
	if err := s.InsertAccount(ctx, duplicate); err == nil {
		t.Fatal("duplicate account identity was accepted")
	}
	name, state, lastError, concurrency := "renamed", "paused", "quota", 4
	if err := s.PatchAccount(ctx, account.ID, AccountPatch{Name: &name, State: &state, LastError: &lastError, Concurrency: &concurrency}); err != nil {
		t.Fatal(err)
	}
	s.SetAccountStateAsync(account.ID, "cooldown", "rate_limit", 500)
	if err := s.PutSetting(ctx, "barrier", "1"); err != nil {
		t.Fatal(err)
	}
	accounts, err = s.LoadAccounts(ctx)
	if err != nil || len(accounts) != 1 || accounts[0].Name != name || accounts[0].Concurrency != 4 || accounts[0].State != "cooldown" || accounts[0].LastError != "rate_limit" || accounts[0].CooldownUntil != 500 || !bytes.Equal(accounts[0].Cred, account.Cred) {
		t.Fatalf("patched account differs, error = %v", err)
	}
	member := MemberRow{ID: "mem-1", Name: "member", Digest: "digest-1", Prefix: "prefix", RPM: 60, Concurrency: 2, Enabled: true, CreatedAt: 10}
	if err := s.InsertMember(ctx, member); err != nil {
		t.Fatal(err)
	}
	members, err := s.LoadMembers(ctx)
	if err != nil || !reflect.DeepEqual(members, []MemberRow{member}) {
		t.Fatalf("member roundtrip differs, error = %v", err)
	}
	duplicateMember := member
	duplicateMember.ID = "mem-2"
	if err := s.InsertMember(ctx, duplicateMember); err == nil {
		t.Fatal("duplicate member digest was accepted")
	}
	rpm, enabled := 0, false
	if err := s.PatchMember(ctx, member.ID, MemberPatch{Name: &name, RPM: &rpm, Concurrency: &concurrency, Enabled: &enabled}); err != nil {
		t.Fatal(err)
	}
	members, err = s.LoadMembers(ctx)
	if err != nil || len(members) != 1 || members[0].Enabled || members[0].RPM != 0 || members[0].Name != name || members[0].Concurrency != 4 || members[0].Digest != member.Digest {
		t.Fatalf("patched member differs, error = %v", err)
	}
	if err := s.DeleteMember(ctx, member.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteAccount(ctx, account.ID); err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{
		s.PatchAccount(ctx, account.ID, AccountPatch{}), s.DeleteAccount(ctx, account.ID),
		s.PatchMember(ctx, member.ID, MemberPatch{}), s.DeleteMember(ctx, member.ID),
	} {
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("missing row operation = %v, want ErrNotFound", err)
		}
	}
}

func TestModelsSettingsAndAudit(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()
	models := []ModelRow{{Alias: "a", Upstream: "upstream-a", Listed: true}, {Alias: "b", Upstream: "upstream-b", Listed: false}}
	if err := s.ReplaceModels(ctx, models); err != nil {
		t.Fatal(err)
	}
	if err := s.ReplaceModels(ctx, []ModelRow{{Alias: "x"}, {Alias: "x"}}); err == nil {
		t.Fatal("duplicate model aliases were accepted")
	}
	got, err := s.LoadModels(ctx)
	if err != nil || !reflect.DeepEqual(got, models) {
		t.Fatalf("failed model replacement changed the original mapping, error = %v", err)
	}
	for _, item := range []struct {
		get func(context.Context, string) (string, error)
		put func(context.Context, string, string) error
	}{
		{s.GetSetting, s.PutSetting}, {s.GetMeta, s.SetMeta},
	} {
		if _, err := item.get(ctx, "key"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("missing key error = %v, want ErrNotFound", err)
		}
		for _, value := range []string{"first", "second", ""} {
			if err := item.put(ctx, "key", value); err != nil {
				t.Fatal(err)
			}
			if got, err := item.get(ctx, "key"); err != nil || got != value {
				t.Fatalf("key roundtrip = %q, error = %v", got, err)
			}
		}
	}
	s.Audit("admin", "create", "acc-1")
	s.Audit("admin", "delete", "acc-2")
	if err := s.PutSetting(ctx, "barrier", "1"); err != nil {
		t.Fatal(err)
	}
	audit, err := s.ListAudit(ctx, 1)
	if err != nil || len(audit) != 1 || audit[0].Action != "delete" || audit[0].Actor != "admin" || audit[0].Target != "acc-2" || audit[0].At <= 0 || audit[0].ID <= 0 {
		t.Fatalf("latest audit row differs, error = %v", err)
	}
	if err := s.ReplaceModels(ctx, nil); err != nil {
		t.Fatal(err)
	}
	got, err = s.LoadModels(ctx)
	if err != nil || len(got) != 0 {
		t.Fatalf("cleared model mapping differs, error = %v", err)
	}
}

func TestUsageGroupsAndPurgeRetainsDaily(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()
	for _, record := range []UsageRecord{
		{At: 1796083200, MemberID: "m1", AccountID: "a1", Model: "x", Status: "ok", Input: 10, Output: 2, CacheRead: 3, CacheWrite: 4},
		{At: 1796083201, MemberID: "m1", AccountID: "a2", Model: "y", Status: "timeout", Input: 20, Output: 5},
		{At: 1796169600, MemberID: "m2", AccountID: "a2", Model: "x", Status: "ok", Input: 30, Output: 6},
	} {
		if !s.RecordUsage(record) {
			t.Fatal("usage was dropped")
		}
	}
	if err := s.PutSetting(ctx, "barrier", "1"); err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		group string
		want  []UsageAgg
	}{
		{"member", []UsageAgg{{Key: "m1", Requests: 2, Errors: 1, Input: 30, Output: 7, CacheRead: 3, CacheWrite: 4}, {Key: "m2", Requests: 1, Input: 30, Output: 6}}},
		{"account", []UsageAgg{{Key: "a1", Requests: 1, Input: 10, Output: 2, CacheRead: 3, CacheWrite: 4}, {Key: "a2", Requests: 2, Errors: 1, Input: 50, Output: 11}}},
		{"model", []UsageAgg{{Key: "x", Requests: 2, Input: 40, Output: 8, CacheRead: 3, CacheWrite: 4}, {Key: "y", Requests: 1, Errors: 1, Input: 20, Output: 5}}},
		{"day", []UsageAgg{{Key: "2026-12-01", Requests: 2, Errors: 1, Input: 30, Output: 7, CacheRead: 3, CacheWrite: 4}, {Key: "2026-12-02", Requests: 1, Input: 30, Output: 6}}},
	} {
		t.Run(item.group, func(t *testing.T) {
			got, err := s.QueryUsage(ctx, UsageQuery{GroupBy: item.group})
			if err != nil || !reflect.DeepEqual(got, item.want) {
				t.Fatalf("aggregates = %+v, want %+v, error = %v", got, item.want, err)
			}
		})
	}
	got, err := s.QueryUsage(ctx, UsageQuery{GroupBy: "member", From: 1796083200, To: 1796169600})
	if err != nil || len(got) != 1 || got[0].Key != "m1" || got[0].Requests != 2 {
		t.Fatalf("date-filtered aggregates = %+v, error = %v", got, err)
	}
	if _, err := s.QueryUsage(ctx, UsageQuery{GroupBy: "invalid"}); err == nil {
		t.Fatal("invalid grouping was accepted")
	}
	if count, err := s.PurgeUsage(ctx, 1796083201); err != nil || count != 1 {
		t.Fatalf("purged rows = %d, error = %v", count, err)
	}
	got, err = s.QueryUsage(ctx, UsageQuery{GroupBy: "day"})
	if err != nil || len(got) != 2 || got[0].Requests != 2 {
		t.Fatalf("purge changed long-lived daily aggregates, error = %v", err)
	}
}

func TestRecordUsageNonblockingWhenFull(t *testing.T) {
	s, _ := newTestStore(t)
	started, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	writerResult := make(chan error, 1)
	go func() {
		writerResult <- s.do(context.Background(), func(*sql.Tx) error {
			close(started)
			<-release
			return nil
		})
	}()
	<-started
	for range 8192 {
		if !s.RecordUsage(UsageRecord{At: 1796083200, Status: "ok"}) {
			t.Fatal("usage queue filled before 8192 entries")
		}
	}
	result := make(chan bool, 1)
	go func() { result <- s.RecordUsage(UsageRecord{}) }()
	select {
	case accepted := <-result:
		if accepted {
			t.Fatal("full usage queue accepted another record")
		}
	case <-time.After(time.Second):
		t.Fatal("RecordUsage() blocked on a full queue")
	}
	releaseOnce.Do(func() { close(release) })
	if err := <-writerResult; err != nil {
		t.Fatal(err)
	}
}

func TestAsyncWritesNonblockingWhenFull(t *testing.T) {
	for _, item := range []struct {
		name    string
		enqueue func(*Store)
	}{
		{"SetAccountStateAsync", func(s *Store) { s.SetAccountStateAsync("acc-1", "cooldown", "rate_limit", 500) }},
		{"Audit", func(s *Store) { s.Audit("admin", "test", "acc-1") }},
	} {
		t.Run(item.name, func(t *testing.T) {
			s, _ := newTestStore(t)
			account := insertTestAccount(t, s)
			started, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
			writerResult := make(chan error, 1)
			go func() {
				writerResult <- s.do(context.Background(), func(*sql.Tx) error {
					close(started)
					<-release
					return nil
				})
			}()
			<-started
			for range 8192 {
				if !s.RecordUsage(UsageRecord{At: 1796083200, Status: "ok"}) {
					t.Fatal("usage queue filled before 8192 entries")
				}
			}
			done := make(chan struct{})
			go func() {
				item.enqueue(s)
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Errorf("%s() blocked on a full queue", item.name)
			}
			releaseOnce.Do(func() { close(release) })
			if err := <-writerResult; err != nil {
				t.Fatal(err)
			}
			<-done
			if err := s.PutSetting(context.Background(), "barrier", "1"); err != nil {
				t.Fatal(err)
			}
			accounts, err := s.LoadAccounts(context.Background())
			if err != nil || !reflect.DeepEqual(accounts, []AccountRow{account}) {
				t.Errorf("dropped state update changed the account, error = %v", err)
			}
			audit, err := s.ListAudit(context.Background(), 1)
			if err != nil || len(audit) != 0 {
				t.Errorf("dropped audit was persisted, error = %v", err)
			}
			if got := s.asyncDropped.Load(); got != 1 {
				t.Errorf("dropped async writes = %d, want 1", got)
			}
			if err := s.Close(); err != nil {
				t.Errorf("Close() after a steady-state drop: %v", err)
			}
		})
	}
}

func TestUsageFlushesOnTimer(t *testing.T) {
	s, dir := newTestStore(t)
	if !s.RecordUsage(UsageRecord{At: 1796083200, Status: "ok"}) {
		t.Fatal("usage was dropped")
	}
	db := independentDB(t, filepath.Join(dir, "pool.db"))
	deadline := time.Now().Add(3 * time.Second)
	for {
		var count, daily int
		err := db.QueryRow(`SELECT (SELECT COUNT(*) FROM usage), (SELECT COALESCE(SUM(requests), 0) FROM usage_daily)`).Scan(&count, &daily)
		if err != nil {
			t.Fatal(err)
		}
		if count != daily {
			t.Fatalf("usage and daily counters were committed separately: %d/%d", count, daily)
		}
		if count == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("partial usage batch was never committed by the timer")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestCloseDrainsConcurrentUsage(t *testing.T) {
	s, dir := newTestStore(t)
	var accepted atomic.Int64
	var producers sync.WaitGroup
	started := make(chan struct{}, 8)
	start := make(chan struct{})
	for range 8 {
		producers.Go(func() {
			if s.RecordUsage(UsageRecord{At: 1796083200, Status: "ok"}) {
				accepted.Add(1)
			}
			started <- struct{}{}
			<-start
			for range 399 {
				if s.RecordUsage(UsageRecord{At: 1796083200, Status: "ok"}) {
					accepted.Add(1)
				}
			}
		})
	}
	for range 8 {
		<-started
	}
	close(start)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	producers.Wait()
	if accepted.Load() < 8 {
		t.Fatal("concurrent shutdown did not exercise accepted usage")
	}
	if s.RecordUsage(UsageRecord{}) {
		t.Fatal("closed store accepted usage")
	}
	if err := s.PutSetting(context.Background(), "closed", "1"); err == nil {
		t.Fatal("closed store accepted a synchronous write")
	}
	db := independentDB(t, filepath.Join(dir, "pool.db"))
	var count int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM usage`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != accepted.Load() {
		t.Fatalf("Close() persisted %d of %d accepted records", count, accepted.Load())
	}
}

func TestTransactionsRollbackAndRespectCancellation(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()
	want := errors.New("rollback requested")
	err := s.do(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO settings(k, v) VALUES ('rollback', '1')`); err != nil {
			return err
		}
		return want
	})
	if !errors.Is(err, want) {
		t.Fatalf("transaction error = %v, want rollback error", err)
	}
	if _, err := s.GetSetting(ctx, "rollback"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("rolled-back setting error = %v, want ErrNotFound", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := s.PutSetting(canceled, "canceled", "1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled write = %v, want context.Canceled", err)
	}
	if _, err := s.GetSetting(ctx, "canceled"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("canceled write became visible, error = %v", err)
	}
}

func TestConnectionPragmasAndReadOnlyPool(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()
	err := s.do(ctx, func(tx *sql.Tx) error {
		var journal string
		if err := tx.QueryRow(`PRAGMA journal_mode`).Scan(&journal); err != nil {
			return err
		}
		if journal != "wal" {
			t.Errorf("journal mode = %q, want wal", journal)
		}
		for _, item := range []struct {
			pragma string
			want   int
		}{{"synchronous", 2}, {"foreign_keys", 1}, {"busy_timeout", 5000}} {
			var got int
			if err := tx.QueryRow(`PRAGMA ` + item.pragma).Scan(&got); err != nil {
				return err
			}
			if got != item.want {
				t.Errorf("%s = %d, want %d", item.pragma, got, item.want)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var connections []*sql.Conn
	defer func() {
		for _, conn := range connections {
			conn.Close()
		}
	}()
	for range 4 {
		conn, err := s.readDB.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		connections = append(connections, conn)
		var queryOnly int
		if err := conn.QueryRowContext(ctx, `PRAGMA query_only`).Scan(&queryOnly); err != nil || queryOnly != 1 {
			t.Fatalf("reader query_only = %d, error = %v", queryOnly, err)
		}
		if _, err := conn.ExecContext(ctx, `INSERT INTO settings(k, v) VALUES ('forbidden', '1')`); err == nil {
			t.Fatal("read connection accepted a write")
		}
	}
	if s.readDB.Stats().MaxOpenConnections != 4 {
		t.Fatal("read pool does not allow four connections")
	}
}

func TestBackupRejectsLiveDatabase(t *testing.T) {
	s, dir := newTestStore(t)
	insertTestAccount(t, s)
	if err := s.Backup(context.Background(), filepath.Join(dir, "pool.db")); err == nil {
		t.Fatal("Backup() accepted the live database as its destination")
	}
	rows, err := s.LoadAccounts(context.Background())
	if err != nil || len(rows) != 1 {
		t.Fatalf("source database changed after invalid backup, error = %v", err)
	}
}

func TestCloseDrainsUsageAfterAsyncWriteFailure(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("Open(): %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	started, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	writerResult := make(chan error, 1)
	go func() {
		writerResult <- s.do(context.Background(), func(*sql.Tx) error {
			close(started)
			<-release
			return nil
		})
	}()
	<-started
	s.enqueueAsync(func(*sql.Tx) error { return errors.New("persistent async write failure") })
	for range 512 {
		if !s.RecordUsage(UsageRecord{At: 1796083200, Status: "ok"}) {
			t.Fatal("usage was dropped")
		}
	}
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	<-s.stop
	releaseOnce.Do(func() { close(release) })
	if err := <-writerResult; err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-closed:
		if err == nil {
			t.Fatal("Close() after discarding a failed async write returned nil")
		}
		if !strings.Contains(err.Error(), "discarded 1 async writes") {
			t.Errorf("Close() error = %v, want discarded count", err)
		}
		if !strings.Contains(err.Error(), "persistent async write failure") {
			t.Errorf("Close() error = %v, want last async write error", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close() blocked after an async write failure")
	}
	db := independentDB(t, filepath.Join(dir, "pool.db"))
	var count, requests int64
	if err := db.QueryRow(`SELECT (SELECT COUNT(*) FROM usage), (SELECT COALESCE(SUM(requests), 0) FROM usage_daily)`).
		Scan(&count, &requests); err != nil {
		t.Fatal(err)
	}
	if count != 512 || requests != 512 {
		t.Errorf("Close() persisted %d/%d healthy usage records, want 512/512", count, requests)
	}
	if got := s.asyncFailed.Load(); got != 1 {
		t.Errorf("failed async writes after Close() = %d, want 1", got)
	}
}

func TestLoadAccountByID(t *testing.T) {
	s, _ := newTestStore(t)
	want := insertTestAccount(t, s)
	other := want
	other.ID, other.Identity, other.Cred = "acc-2", "identity-2", []byte{0x93}
	if err := s.InsertAccount(t.Context(), other); err != nil {
		t.Fatal(err)
	}
	got, err := s.LoadAccount(t.Context(), want.ID)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("LoadAccount returned the wrong row, error = %v", err)
	}
	if _, err := s.LoadAccount(t.Context(), "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing account error = %v, want ErrNotFound", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.LoadAccount(ctx, want.ID); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled read error = %v", err)
	}
	if err := s.DeleteAccount(t.Context(), want.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.LoadAccount(t.Context(), want.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted account error = %v, want ErrNotFound", err)
	}
}
