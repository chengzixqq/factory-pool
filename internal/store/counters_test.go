package store

import (
	"context"
	"database/sql"
	"errors"
	"testing"
)

func TestAsyncCountersExposeDiscardedWrites(t *testing.T) {
	s, _ := newTestStore(t)
	s.enqueueAsync(func(*sql.Tx) error { return errors.New("invalid async write") })
	if err := s.SetMeta(context.Background(), "barrier", "done"); err != nil {
		t.Fatal(err)
	}
	if s.AsyncFailed() != 1 || s.AsyncDropped() != 0 {
		t.Fatalf("async failure counters = %d/%d, want 1/0", s.AsyncFailed(), s.AsyncDropped())
	}
	s.mu.Lock()
	s.SetAccountStateAsync("missing", "disabled", "", 0)
	s.mu.Unlock()
	if s.AsyncDropped() != 1 {
		t.Fatalf("async dropped = %d, want 1", s.AsyncDropped())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s.Audit("admin", "after-close", "")
	if s.AsyncDropped() != 2 || s.AsyncFailed() != 1 {
		t.Fatal("closed-store drop or failure count is not observable")
	}
}
