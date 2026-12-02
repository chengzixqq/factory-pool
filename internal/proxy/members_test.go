package proxy

import (
	"errors"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"factorypool/internal/store"
	"factorypool/internal/vault"
)

const memberKey = "fpk_test_member_secret"

func memberRow() store.MemberRow {
	return store.MemberRow{ID: "member-1", Name: "test", Digest: vault.Digest(memberKey), Enabled: true}
}

func TestMembersAuthenticationAndUpdates(t *testing.T) {
	row := memberRow()
	m := NewMembers([]store.MemberRow{row})
	for _, tc := range []struct {
		name, auth, key string
		want            bool
	}{
		{"bearer", "Bearer " + memberKey, "", true},
		{"case insensitive scheme", "bearer " + memberKey, "", true},
		{"api key", "", memberKey, true},
		{"unknown", "Bearer unknown", "", false},
		{"bearer precedence", "Bearer unknown", memberKey, false},
		{"missing", "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest("GET", "/v1/models", nil)
			req.Header.Set("Authorization", tc.auth)
			req.Header.Set("x-api-key", tc.key)
			mem, ok := m.Authenticate(req)
			if ok != tc.want {
				t.Fatalf("authenticated = %t, want %t", ok, tc.want)
			}
			if ok && (mem.ID != row.ID || mem.Name != row.Name) {
				t.Fatalf("wrong member %+v", mem)
			}
		})
	}
	req := httptest.NewRequest("GET", "/v1/models", nil)
	req.Header.Set("x-api-key", memberKey)
	old, _ := m.Authenticate(req)
	row.Name, row.Concurrency = "changed", 1
	m.Upsert(row)
	updated, ok := m.Authenticate(req)
	if !ok || updated.Name != "changed" || old.Name != "test" {
		t.Fatal("update did not publish an immutable member snapshot")
	}
	row.Enabled = false
	m.Upsert(row)
	if _, ok := m.Authenticate(req); ok {
		t.Fatal("disabled member authenticated")
	}
	row.Enabled = true
	row.Digest = vault.Digest("fpk_replacement")
	m.Upsert(row)
	if _, ok := m.Authenticate(req); ok {
		t.Fatal("old digest still authenticates")
	}
	req.Header.Set("x-api-key", "fpk_replacement")
	if _, ok := m.Authenticate(req); !ok {
		t.Fatal("replacement digest rejected")
	}
	m.Remove(row.ID)
	if _, ok := m.Authenticate(req); ok {
		t.Fatal("removed member authenticated")
	}
}

func TestMembersLimitsAndRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		row := memberRow()
		row.RPM, row.Concurrency = 2, 1
		m := NewMembers([]store.MemberRow{row})
		mem := &Member{ID: row.ID, RPM: 2, Concurrency: 1}
		release, err := m.Begin(mem)
		if err != nil {
			t.Fatal(err)
		}
		_, err = m.Begin(mem)
		requireRateLimit(t, err)
		row.Name = "updated in flight"
		m.Upsert(row)
		_, err = m.Begin(mem)
		requireRateLimit(t, err)
		release()
		release()
		second, err := m.Begin(mem)
		if err != nil {
			t.Fatalf("rejected attempts consumed RPM or release failed: %v", err)
		}
		second()
		_, err = m.Begin(mem)
		requireRateLimit(t, err)
		time.Sleep(time.Minute)
		third, err := m.Begin(mem)
		if err != nil {
			t.Fatalf("RPM did not reset: %v", err)
		}
		third()
		row.RPM, row.Concurrency = 0, 0
		m.Upsert(row)
		for range 100 {
			done, err := m.Begin(mem)
			if err != nil {
				t.Fatal("zero limit rejected request")
			}
			defer done()
		}
	})
}

func requireRateLimit(t *testing.T, err error) {
	t.Helper()
	var requestError *RequestError
	if !errors.As(err, &requestError) || requestError.Status != 429 || requestError.Type != "rate_limit_error" {
		t.Fatalf("limit error = %v, want 429 rate_limit_error", err)
	}
}

func TestMembersConcurrentBegin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		row := memberRow()
		row.Concurrency = 1
		m := NewMembers([]store.MemberRow{row})
		var admitted atomic.Int64
		var wg sync.WaitGroup
		releaseAll := make(chan struct{})
		for range 32 {
			wg.Go(func() {
				done, err := m.Begin(&Member{ID: row.ID, Concurrency: 1})
				if err == nil {
					admitted.Add(1)
					<-releaseAll
					done()
				}
			})
		}
		synctest.Wait()
		if admitted.Load() != 1 {
			t.Errorf("concurrent admissions = %d, want 1", admitted.Load())
		}
		close(releaseAll)
		wg.Wait()
		done, err := m.Begin(&Member{ID: row.ID, Concurrency: 1})
		if err != nil {
			t.Fatal(err)
		}
		done()
	})
}
