package refresh

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"factorypool/internal/pool"
	"factorypool/internal/store"
)

func TestPendingPathRejectsInvalidAccountIDs(t *testing.T) {
	r := &Refresher{opt: Options{DataDir: t.TempDir()}}
	for _, id := range []string{"a/b", "..", "."} {
		if _, err := r.pendingPath(id); err == nil {
			t.Errorf("pendingPath(%q) accepted an invalid filename", id)
		}
	}
}

func TestRefreshPersistsWhenAccountIDCannotBeSpilled(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		const id = "a/b"
		exp := time.Now().Add(time.Hour)
		old := f.add(id, exp)
		db, err := store.Open(f.r.opt.DataDir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		}()
		row := store.AccountRow{
			ID: id, Identity: id, State: "active", Concurrency: 1,
			Cred: SealCred(f.v, id, "old access", old), CredVersion: 1, AccessExp: exp.Unix(),
		}
		if err := db.InsertAccount(t.Context(), row); err != nil {
			t.Fatal(err)
		}
		f.r.s = db

		if err := f.r.RefreshNow(t.Context(), id); err != nil {
			t.Error("RefreshNow returned an error, want nil")
		}
		if got := f.r.Unpersisted(); got != 0 {
			t.Errorf("Unpersisted() = %d, want 0", got)
		}
		saved, err := db.LoadAccount(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		if saved.CredVersion != 2 {
			t.Errorf("stored credential version = %d, want 2", saved.CredVersion)
		}
		a, rt, err := OpenCred(f.v, id, saved.Cred)
		if err != nil || a == "" || a == "old access" || rt == "" || rt == old {
			t.Error("SQLite row did not contain the rotated credentials")
		}
	})
}

// Dropping the spill, writing plaintext, or removing it before a verified
// commit loses the only usable refresh credential during a store outage.
func TestPendingCredentialsSpilledBeforeDatabaseWrite(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		old := f.add("u1", time.Now().Add(time.Hour))
		path := filepath.Join(f.r.opt.DataDir, "pending-creds", "u1")
		fail := true
		var want store.AccountRow
		checkFile := func(row store.AccountRow) {
			t.Helper()
			data, err := os.ReadFile(path)
			if err != nil {
				t.Error("sealed rotation missing before database write")
				return
			}
			var record struct {
				Cred    []byte `json:"cred"`
				Version int64  `json:"version"`
				Exp     int64  `json:"exp"`
				At      int64  `json:"at"`
			}
			if json.Unmarshal(data, &record) != nil || !bytes.Equal(record.Cred, row.Cred) || record.Version != row.CredVersion || record.Exp != row.AccessExp || record.At != row.RefreshedAt {
				t.Error("spill does not preserve sealed credentials and metadata")
			}
			a, rt, err := OpenCred(f.v, "u1", record.Cred)
			if err != nil || bytes.Contains(data, []byte(a)) || bytes.Contains(data, []byte(rt)) || bytes.Contains(data, []byte(old)) || bytes.Contains(data, []byte("old access")) {
				t.Error("spill contains plaintext credentials or invalid ciphertext")
			}
			info, err := os.Stat(path)
			if err != nil || info.Mode().Perm() != 0600 {
				t.Error("spill permissions must be 0600")
			}
			entries, err := os.ReadDir(filepath.Dir(path))
			if err != nil || len(entries) != 1 || entries[0].Name() != "u1" {
				t.Error("spill left temporary files")
			}
		}
		f.s.beforeSave = func(_ context.Context, row store.AccountRow) error {
			want = row
			checkFile(row)
			if fail {
				return errors.New("database unavailable")
			}
			return nil
		}
		if err := f.r.RefreshNow(t.Context(), "u1"); err == nil {
			t.Fatal("failed write returned success")
		}
		checkFile(want)
		if f.r.Unpersisted() != 1 {
			t.Fatal("failed write lost pending generation")
		}
		fail = false
		stop, done := f.run()
		stop()
		<-done
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) || f.r.Unpersisted() != 0 {
			t.Fatal("verified commit did not remove spill")
		}
	})
}

type cancelAfterLoadStore struct {
	*fakeStore
	cancel context.CancelFunc
}

func (s *cancelAfterLoadStore) LoadAccount(ctx context.Context, id string) (store.AccountRow, error) {
	row, err := s.fakeStore.LoadAccount(ctx, id)
	if err == nil {
		s.cancel()
	}
	return row, err
}

func TestPendingSpillTracksWinnerAtShutdownDeadline(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now().Add(time.Hour))
		f.s.beforeSave = func(context.Context, store.AccountRow) error {
			return errors.New("database unavailable")
		}
		_ = f.r.RefreshNow(t.Context(), "u1")
		f.s.beforeSave = nil
		winner := SealCred(f.v, "u1", "winner access", "winner refresh")
		f.s.mu.Lock()
		f.s.rows["u1"] = store.AccountRow{ID: "u1", State: "active", Cred: winner, CredVersion: 2, AccessExp: time.Now().Add(time.Hour).Unix()}
		f.s.mu.Unlock()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		f.r.s = &cancelAfterLoadStore{fakeStore: f.s, cancel: cancel}
		f.r.retryPending(ctx)
		data, err := os.ReadFile(filepath.Join(f.r.opt.DataDir, "pending-creds", "u1"))
		var record pendingRecord
		if err != nil || json.Unmarshal(data, &record) != nil || !bytes.Equal(record.Cred, winner) || record.Version != 3 {
			t.Error("shutdown deadline left the losing generation in the spill")
		}
		if f.r.Unpersisted() != 1 || f.m.RefreshCount("u1") != 1 {
			t.Error("canceled reconciliation discarded pending or rotated again")
		}
		f.r.s = f.s
		stop, done := f.run()
		stop()
		<-done
		row, err := f.s.LoadAccount(t.Context(), "u1")
		if err != nil || row.CredVersion != 3 || !bytes.Equal(row.Cred, winner) || f.r.Unpersisted() != 0 {
			t.Error("winner failed recovery after the canceled reconciliation")
		}
	})
}

func TestShutdownBoundsPermanentPersistenceFailure(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		f.add("u1", time.Now().Add(time.Hour))
		var recovering atomic.Bool
		f.s.beforeSave = func(context.Context, store.AccountRow) error {
			if recovering.Load() {
				return nil
			}
			return errors.New("database unavailable")
		}
		_ = f.r.RefreshNow(t.Context(), "u1")
		stop, done := f.run()
		start := time.Now()
		stop()
		select {
		case <-done:
			if time.Since(start) > 30*time.Second || f.r.Unpersisted() != 1 {
				t.Error("shutdown exceeded 30 seconds or discarded pending")
			}
		case <-time.After(31 * time.Second):
			t.Error("shutdown waited indefinitely for a failed store")
			recovering.Store(true)
			<-done
		}
		if _, err := os.Stat(filepath.Join(f.r.opt.DataDir, "pending-creds", "u1")); err != nil {
			t.Error("shutdown lost recovery ciphertext")
		}
		if logs := f.log.String(); !strings.Contains(logs, "shutdown") || !strings.Contains(logs, "u1") || !strings.Contains(logs, "level=ERROR") {
			t.Error("shutdown did not log remaining account IDs")
		}
	})
}

// Work admitted before cancellation can still be waiting for a slot or a
// rate token. Neither queue may send a new request after the stop boundary.
func TestShutdownDoesNotRotateQueuedWork(t *testing.T) {
	for _, tc := range []struct {
		name string
		rate float64
	}{
		{name: "worker_slot", rate: 1000},
		{name: "rate_limiter", rate: 0.01},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFixture(t, Options{Concurrency: 1, Rate: tc.rate}, func(t *testing.T, f *fixture) {
				f.add("u1", time.Now().Add(time.Hour))
				f.add("u2", time.Now().Add(time.Hour))
				stop, done := f.run()
				if tc.name == "worker_slot" {
					f.r.slots <- struct{}{}
				} else {
					if err := f.r.RefreshNow(t.Context(), "u1"); err != nil {
						t.Fatal(err)
					}
				}
				result := make(chan error, 1)
				go func() { result <- f.r.RefreshNow(t.Context(), "u2") }()
				synctest.Wait()
				stop()
				synctest.Wait()
				if tc.name == "worker_slot" {
					<-f.r.slots
				}
				<-done
				if err := <-result; err == nil || f.m.RefreshCount("u2") != 0 {
					t.Error("queued work consumed a token after shutdown")
				}
			})
		})
	}
}

func TestPendingDefersNonUrgentAccounts(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		f.add("pending", time.Now().Add(time.Hour))
		f.add("manual", time.Now().Add(time.Hour))
		f.add("scheduled", time.Now().Add(time.Hour))
		f.add("urgent", time.Now().Add(time.Hour))
		var recovering atomic.Bool
		f.s.beforeSave = func(_ context.Context, row store.AccountRow) error {
			if row.ID == "pending" && !recovering.Load() {
				return errors.New("database unavailable")
			}
			return nil
		}
		_ = f.r.RefreshNow(t.Context(), "pending")
		stop, done := f.run()
		defer func() { recovering.Store(true); stop(); <-done }()
		if err := f.r.RefreshNow(t.Context(), "manual"); err == nil || f.m.RefreshCount("manual") != 0 {
			t.Error("manual proactive refresh ignored global pending")
		}
		f.r.mu.Lock()
		f.r.queueLocked(f.r.entryLocked("scheduled"), time.Now())
		f.r.mu.Unlock()
		f.r.Urgent("urgent")
		time.Sleep(time.Second)
		synctest.Wait()
		if f.m.RefreshCount("urgent") != 1 || f.m.RefreshCount("scheduled") != 0 {
			t.Error("pending gate blocked urgent work or consumed proactive token")
		}
		recovering.Store(true)
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if f.r.Unpersisted() != 0 || f.m.RefreshCount("manual") != 1 || f.m.RefreshCount("scheduled") != 1 {
			t.Error("deferred accounts did not recover after persistence resumed")
		}
	})
}

func TestRefreshCounts(t *testing.T) {
	withFixture(t, Options{}, func(t *testing.T, f *fixture) {
		want := map[string]int64{"success": 0, "invalid_grant": 0, "uncertain": 0, "persist_failed": 0, "spill_failed": 0}
		if !reflect.DeepEqual(f.r.Counts(), want) {
			t.Fatal("missing zero result counters")
		}
		f.add("u1", time.Now().Add(time.Hour))
		f.add("u2", time.Now().Add(time.Hour))
		f.s.beforeSave = func(context.Context, store.AccountRow) error { return errors.New("database unavailable") }
		_ = f.r.RefreshNow(t.Context(), "u1")
		f.m.DropAfterRotate("u2", 1)
		f.r.Urgent("u2")
		_ = f.r.RefreshNow(t.Context(), "u2")
		want["invalid_grant"], want["uncertain"], want["persist_failed"] = 1, 1, 1
		if !reflect.DeepEqual(f.r.Counts(), want) {
			t.Error("background results were not counted")
		}
		f.s.beforeSave = nil
		stop, done := f.run()
		stop()
		<-done
		want["success"] = 1
		if !reflect.DeepEqual(f.r.Counts(), want) {
			t.Error("confirmed pending recovery was not counted")
		}
		snapshot := f.r.Counts()
		snapshot["success"] = -1
		if !reflect.DeepEqual(f.r.Counts(), want) {
			t.Error("caller changed internal counters")
		}
		snap, _ := f.p.Get("u2")
		if snap.State != pool.NeedsLogin {
			t.Fatal("counters changed invalid-grant handling")
		}
	})
}
