package pool

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// Called inside a synctest bubble, so Now, queue timers and Run's ticker
// all share the same virtual clock.
func testOptions() Options {
	return Options{
		DefaultCap: 2, QueueWait: time.Second, QueueMax: 8,
		StickyTTL: time.Hour, StickyMax: 8, Now: time.Now, Seed: 19,
		QuotaCooldown: func() time.Duration { return 9 * time.Minute },
	}
}

func accountAt(id string, now time.Time) AccountInit {
	return AccountInit{
		ID: id, Name: id, Identity: "subject-" + id, State: Active,
		AccessToken: "test-access", RefreshToken: "test-refresh", CredVersion: 1,
		AccessExp: now.Add(12 * time.Hour), RefreshedAt: now.Add(-time.Hour),
	}
}

func acquire(t *testing.T, p *Pool, key string, exclude ...string) *Lease {
	t.Helper()
	l, err := p.Acquire(t.Context(), key, exclude)
	if err != nil || l == nil {
		t.Fatalf("Acquire(%q, %v) failed: %v", key, exclude, err)
	}
	return l
}

func overloaded(t *testing.T, p *Pool, exclude ...string) {
	t.Helper()
	l, err := p.Acquire(t.Context(), "", exclude)
	if l != nil || !errors.Is(err, ErrOverloaded) {
		t.Fatalf("expected overload, got lease=%t error=%v", l != nil, err)
	}
}

func snapshot(t *testing.T, p *Pool, id string) Snapshot {
	t.Helper()
	s, ok := p.Get(id)
	if !ok {
		t.Fatalf("missing account %q", id)
	}
	return s
}

type acquireResult struct {
	l   *Lease
	err error
}

func queued(t *testing.T, p *Pool, ctx context.Context, waiting int, exclude ...string) <-chan acquireResult {
	t.Helper()
	result := make(chan acquireResult, 1)
	go func() {
		l, err := p.Acquire(ctx, "", exclude)
		result <- acquireResult{l, err}
	}()
	synctest.Wait()
	if got := p.Stats().Waiting; got != waiting {
		t.Fatalf("waiting = %d, want %d", got, waiting)
	}
	return result
}

func handed(t *testing.T, ch <-chan acquireResult) *Lease {
	t.Helper()
	select {
	case r := <-ch:
		if r.err != nil || r.l == nil {
			t.Fatalf("handoff failed: %v", r.err)
		}
		return r.l
	case <-time.After(100 * time.Millisecond):
		t.Fatal("no handoff within 100ms")
		return nil
	}
}

func TestAcquireRespectsCap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := New(testOptions())
		p.Upsert(accountAt("A", time.Now()))
		first, second := acquire(t, p, ""), acquire(t, p, "")
		firstCopy := *first
		third := queued(t, p, t.Context(), 1)
		var releases sync.WaitGroup
		for range 8 {
			releases.Go(func() { first.Release(16) })
		}
		releases.Wait()
		firstCopy.Release(16)
		l := handed(t, third)
		if s := snapshot(t, p, "A"); l.AccountID != "A" || s.Inflight != 2 || s.RecentTokens != 16 {
			t.Fatalf("bad cap or duplicate release: inflight=%d recent=%g", s.Inflight, s.RecentTokens)
		}
		time.Sleep(time.Hour)
		second.Release(4)
		l.Release(0)
		if s := snapshot(t, p, "A"); s.RecentTokens != 12 || s.Inflight != 0 {
			t.Fatalf("after half-life: inflight=%d recent=%g", s.Inflight, s.RecentTokens)
		}
	})
}

func TestQueueTimeoutOverloaded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := testOptions()
		o.DefaultCap, o.QueueWait = 1, 50*time.Millisecond
		p := New(o)
		p.Upsert(accountAt("A", time.Now()))
		l := acquire(t, p, "")
		start := time.Now()
		overloaded(t, p)
		if elapsed := time.Since(start); elapsed != o.QueueWait || p.Stats().Waiting != 0 {
			t.Fatalf("timeout after %v, waiting=%d", elapsed, p.Stats().Waiting)
		}
		l.Release(0)
	})
}

func TestQueueFullOverloadedImmediately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := testOptions()
		o.QueueMax = 1
		p := New(o)
		ctx, cancel := context.WithCancel(t.Context())
		first := queued(t, p, ctx, 1)
		start := time.Now()
		overloaded(t, p)
		if elapsed := time.Since(start); elapsed >= 5*time.Millisecond {
			t.Fatalf("full queue took %v", elapsed)
		}
		cancel()
		if r := <-first; r.l != nil || !errors.Is(r.err, context.Canceled) || p.Stats().Waiting != 0 {
			t.Fatalf("cancelled waiter: lease=%t err=%v stats=%+v", r.l != nil, r.err, p.Stats())
		}
	})
}

func TestWaitersFIFO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := testOptions()
		o.DefaultCap = 1
		p := New(o)
		p.Upsert(accountAt("A", time.Now()))
		l := acquire(t, p, "")
		waiters := []<-chan acquireResult{
			queued(t, p, t.Context(), 1), queued(t, p, t.Context(), 2), queued(t, p, t.Context(), 3),
		}
		for i, next := range waiters {
			l.Release(1)
			// The account has already been reserved before the waiter runs.
			if s := p.Stats(); s.Waiting != 2-i || s.Inflight != 1 {
				t.Fatalf("handoff %d: stats=%+v", i, s)
			}
			l = handed(t, next)
			if l.AccountID != "A" {
				t.Fatalf("waiter %d got %q", i, l.AccountID)
			}
		}
		l.Release(0)
	})
	t.Run("cancel during handoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			o := testOptions()
			o.DefaultCap = 1
			p := New(o)
			p.Upsert(accountAt("A", time.Now()))
			for range 16 {
				busy := acquire(t, p, "")
				ctx, cancel := context.WithCancel(t.Context())
				w := queued(t, p, ctx, 1)
				go cancel()
				busy.Release(0)
				r := <-w
				switch {
				case r.err == nil && r.l != nil:
					r.l.Release(0)
				case r.l == nil && errors.Is(r.err, context.Canceled):
				default:
					t.Fatalf("cancel vs handoff: lease=%t err=%v", r.l != nil, r.err)
				}
				if s := p.Stats(); s.Inflight != 0 || s.Waiting != 0 {
					t.Fatalf("unclaimed reservation: %+v", s)
				}
			}
		})
	})
}

func TestP2CPrefersIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := New(testOptions())
		p.Upsert(accountAt("A", time.Now()))
		a := acquire(t, p, "")
		p.Upsert(accountAt("B", time.Now()))
		b := acquire(t, p, "")
		if b.AccountID != "B" {
			t.Fatalf("expected idle B, got %q", b.AccountID)
		}
		b.Release(10)
		a.Release(50)
		next := acquire(t, p, "")
		if next.AccountID != "B" {
			t.Fatalf("equal inflight: expected lower-usage B, got %q", next.AccountID)
		}
		next.Release(0)
	})
}

func TestStickyReuseAndFallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := testOptions()
		o.StickyMax, o.StickyTTL = 2, time.Minute
		p := New(o)
		p.Upsert(accountAt("A", time.Now()))
		a := acquire(t, p, "key")
		p.Upsert(accountAt("B", time.Now()))
		aa := acquire(t, p, "key")
		b := acquire(t, p, "key")
		a.Release(0)
		aa.Release(0)
		bb := acquire(t, p, "key")
		if aa.AccountID != "A" || b.AccountID != "B" || bb.AccountID != "B" {
			t.Fatalf("sticky selections = %q, %q, %q", aa.AccountID, b.AccountID, bb.AccountID)
		}
		b.Release(20)
		bb.Release(20)
		acquire(t, p, "second", "A").Release(0) // second also binds to B
		acquire(t, p, "key").Release(0)         // make key most recently used
		acquire(t, p, "third").Release(0)
		l := acquire(t, p, "key")
		if l.AccountID != "B" {
			t.Fatal("recently used binding was evicted")
		}
		l.Release(0)
		l = acquire(t, p, "second")
		if l.AccountID != "A" {
			t.Fatal("least recently used binding survived StickyMax")
		}
		l.Release(0)
		time.Sleep(time.Minute)
		l = acquire(t, p, "key")
		if l.AccountID != "A" {
			t.Fatal("expired sticky entry overrode lower usage")
		}
		l.Release(0)
	})
}

func TestExcludeSkipsTried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := New(testOptions())
		p.Upsert(accountAt("A", time.Now()))
		acquire(t, p, "key").Release(0)
		p.Upsert(accountAt("B", time.Now()))
		for range 32 {
			l := acquire(t, p, "key", "A")
			if l.AccountID != "B" {
				t.Fatalf("excluded account %q was leased", l.AccountID)
			}
			l.Release(0)
		}
		p.SetCap("B", 1)
		l := acquire(t, p, "", "A")
		ctx, cancel := context.WithCancel(t.Context())
		head := queued(t, p, ctx, 1, "A", "B")
		next := queued(t, p, t.Context(), 2, "A")
		directCtx, directCancel := context.WithCancel(t.Context())
		defer directCancel()
		direct := make(chan acquireResult, 1)
		go func() {
			l, err := p.Acquire(directCtx, "", nil)
			direct <- acquireResult{l, err}
		}()
		synctest.Wait()
		select {
		case result := <-direct:
			if result.err != nil || result.l == nil || result.l.AccountID != "A" {
				t.Fatalf("new request did not use free A: lease=%v error=%v", result.l, result.err)
			}
			result.l.Release(0)
		default:
			directCancel()
			synctest.Wait()
			<-direct
			t.Fatal("new request queued behind a head that excluded every available account")
		}
		l.Release(0)
		synctest.Wait()
		if p.Stats().Waiting != 1 {
			t.Fatal("queue did not skip the excluded head for the next eligible waiter")
		}
		cancel()
		if r := <-head; !errors.Is(r.err, context.Canceled) || r.l != nil {
			t.Fatal("excluded head was not cancelled")
		}
		if lease := handed(t, next); lease.AccountID != "B" {
			t.Fatalf("next eligible waiter received %q, want B", lease.AccountID)
		} else {
			lease.Release(0)
		}
	})
}

func TestCancelWaiterRechecksHandoffWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := testOptions()
		o.DefaultCap, o.QueueMax, o.QueueWait = 1, 9, 30*time.Second
		p := New(o)
		p.Upsert(accountAt("A", time.Now()))
		p.Upsert(accountAt("B", time.Now()))
		busyA := acquire(t, p, "", "B")
		defer busyA.Release(0)
		busyB := acquire(t, p, "", "A")
		defer busyB.Release(0)

		ctx, cancelAll := context.WithCancel(t.Context())
		defer cancelAll()
		thirdCtx, cancelThird := context.WithCancel(ctx)
		defer cancelThird()
		var blocked [8]<-chan acquireResult
		for i := range blocked {
			waitCtx := ctx
			if i == 2 {
				waitCtx = thirdCtx
			}
			blocked[i] = queued(t, p, waitCtx, i+1, "A")
		}
		next := queued(t, p, ctx, 9)

		time.Sleep(8 * time.Second)
		busyA.Release(0)
		synctest.Wait()
		if s := p.Stats(); s.Waiting != 9 || s.Inflight != 1 {
			t.Fatalf("handoff reached beyond the first eight waiters: %+v", s)
		}
		cancelThird()
		if r := <-blocked[2]; r.l != nil || !errors.Is(r.err, context.Canceled) {
			t.Fatalf("third waiter cancellation: lease=%v error=%v", r.l, r.err)
		}
		lease := handed(t, next)
		defer lease.Release(0)
		if lease.AccountID != "A" {
			t.Fatalf("ninth waiter received %q, want A", lease.AccountID)
		}
		if s := p.Stats(); s.Waiting != 7 || s.Inflight != 2 {
			t.Fatalf("handoff after non-head cancellation: %+v", s)
		}

		cancelAll()
		synctest.Wait()
		lease.Release(0)
		busyB.Release(0)
		if s := p.Stats(); s.Waiting != 0 || s.Inflight != 0 {
			t.Fatalf("waiter cancellation leaked a reservation: %+v", s)
		}
	})
}

func TestReport429Backoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := New(testOptions())
		now := time.Now()
		p.Upsert(accountAt("A", now))
		check := func(kind OutcomeKind, retry, want time.Duration) {
			t.Helper()
			p.Report("A", Outcome{Kind: kind, RetryAfter: retry, Message: "back off"})
			s := snapshot(t, p, "A")
			if s.State != Cooling || !s.CooldownUntil.Equal(now.Add(want)) || s.LastError != "back off" {
				t.Fatalf("report %v: state=%s until=%v error=%q", kind, s.State, s.CooldownUntil, s.LastError)
			}
		}
		for _, d := range []time.Duration{30, 60, 120} {
			check(RateLimited, 0, d*time.Second)
		}
		check(RateLimited, 7*time.Second, 7*time.Second)
		for _, minutes := range []int{8, 16, 30, 30} {
			check(RateLimited, 0, time.Duration(minutes)*time.Minute)
		}
		for range 64 {
			check(RateLimited, 0, 30*time.Minute)
		}
		p.Report("A", Outcome{Kind: OK})
		check(RateLimited, 0, 30*time.Second)
		check(Quota, 0, 9*time.Minute)
		check(Quota, 2*time.Minute, 2*time.Minute)
		check(ServerError, 0, 30*time.Second)
		check(Network, 0, 10*time.Second)
		p.SetDisabled("A", true)
		p.Report("A", Outcome{Kind: OK})
		p.SetDisabled("A", false)
		check(RateLimited, 0, 30*time.Second)
	})
}

func TestReport401(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := testOptions()
		o.QueueMax = 0
		refreshes := make(chan string, 4)
		o.OnNeedsRefresh = func(id string) { refreshes <- id }
		p := New(o)
		for i, age := range []time.Duration{time.Minute, time.Hour, 5 * time.Minute} {
			a := accountAt(fmt.Sprint(i), time.Now())
			a.RefreshedAt = time.Now().Add(-age)
			p.Upsert(a)
			p.Report(a.ID, Outcome{Kind: Unauthorized, Message: "401"})
			s := snapshot(t, p, a.ID)
			if age < 5*time.Minute {
				if s.State != NeedsLogin || s.LastError != "401" {
					t.Fatalf("recent refresh: %+v", s)
				}
			} else {
				if s.State != Active || <-refreshes != a.ID {
					t.Fatalf("expected urgent refresh on active %s", a.ID)
				}
				p.Report(a.ID, Outcome{Kind: Unauthorized})
			}
			overloaded(t, p)
		}
		p.Report("1", Outcome{Kind: Forbidden, Message: "403"})
		if s := snapshot(t, p, "1"); s.State != NeedsLogin || s.LastError != "403" {
			t.Fatalf("forbidden: %+v", s)
		}
		synctest.Wait()
		if len(refreshes) != 0 {
			t.Fatalf("unexpected refresh count: %d", len(refreshes))
		}
	})
}

func TestLeaseReportIgnoresOldCredentialFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := testOptions()
		var refreshes []string
		o.OnNeedsRefresh = func(id string) { refreshes = append(refreshes, id) }
		p := New(o)
		a := accountAt("A", time.Now())
		p.Upsert(a)
		first, late := acquire(t, p, ""), acquire(t, p, "")

		first.Report(Outcome{Kind: Unauthorized, Message: "401"})
		if s := snapshot(t, p, "A"); s.State != Active {
			t.Fatalf("first unauthorized report changed active state: %+v", s)
		}
		if len(refreshes) != 1 || refreshes[0] != "A" {
			t.Fatalf("current-token 401 refresh notifications = %v, want [A]", refreshes)
		}
		if !p.UpdateToken("A", "fresh-access", "fresh-refresh", time.Now().Add(time.Hour), 2) {
			t.Fatal("successful refresh was rejected")
		}

		late.Report(Outcome{Kind: Unauthorized, Message: "late 401"})
		if s := snapshot(t, p, "A"); s.State != Active {
			t.Fatalf("late old-token 401 changed account state: %+v", s)
		}
		late.Report(Outcome{Kind: Forbidden, Message: "late 403"})
		if s := snapshot(t, p, "A"); s.State != Active {
			t.Fatalf("late old-token 403 changed account state: %+v", s)
		}
		first.Release(0)
		late.Release(0)

		current := acquire(t, p, "")
		if current.AccessToken != "fresh-access" {
			t.Fatalf("new lease has access token %q, want fresh-access", current.AccessToken)
		}
		current.Report(Outcome{Kind: Unauthorized, Message: "fresh 401"})
		if s := snapshot(t, p, "A"); s.State != NeedsLogin || s.LastError != "fresh 401" {
			t.Fatalf("current-token 401 after refresh: %+v", s)
		}
		current.Release(0)

		p.Upsert(accountAt("B", time.Now()))
		current = acquire(t, p, "")
		current.Report(Outcome{Kind: Forbidden, Message: "current 403"})
		if s := snapshot(t, p, "B"); s.State != NeedsLogin || s.LastError != "current 403" {
			t.Fatalf("current-token 403: %+v", s)
		}
		current.Release(0)
	})
}

func TestCooldownExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := testOptions()
		o.QueueWait = time.Minute
		var p *Pool
		var states []State
		o.OnStateChange = func(s Snapshot) {
			p.Stats() // callback may re-enter the pool
			states = append(states, s.State)
		}
		p = New(o)
		p.Upsert(accountAt("A", time.Now()))
		synctest.Wait()
		states = nil
		p.Report("A", Outcome{Kind: Network})
		p.Report("A", Outcome{Kind: ServerError})
		w := queued(t, p, t.Context(), 1)
		time.Sleep(10 * time.Second)
		p.expireCooldowns()
		if s := snapshot(t, p, "A"); s.State != Cooling || p.Stats().Waiting != 1 {
			t.Fatalf("obsolete heap entry restored account: %+v", s)
		}
		time.Sleep(21 * time.Second)
		p.expireCooldowns()
		l := handed(t, w)
		if l.AccountID != "A" || snapshot(t, p, "A").State != Active {
			t.Fatalf("expiry did not restore A")
		}
		l.Release(0)
		synctest.Wait()
		if fmt.Sprint(states) != "[cooling cooling active]" {
			t.Fatalf("cooldown notifications = %v", states)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { p.Run(ctx); close(done) }()
		a := accountAt("B", time.Now())
		a.State, a.CooldownUntil = Cooling, time.Now().Add(time.Second)
		p.Upsert(a)
		synctest.Wait()
		time.Sleep(time.Second)
		synctest.Wait()
		if snapshot(t, p, "B").State != Active {
			t.Fatal("ticker did not restore imported cooldown")
		}
		cancel()
		<-done
	})
	t.Run("state callback does not hold up scheduler", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			o := testOptions()
			resume := make(chan struct{})
			states := make(chan State, 2)
			o.OnStateChange = func(s Snapshot) {
				<-resume
				states <- s.State
			}
			p := New(o)
			p.Upsert(accountAt("A", time.Now()))
			p.Report("A", Outcome{Kind: Network})
			p.SetDisabled("A", true)
			if p.Stats() != (Stats{Disabled: 1}) {
				t.Fatal("memory state depends on callback completion")
			}
			close(resume)
			if <-states != Cooling || <-states != Disabled {
				t.Fatal("state callbacks arrived out of order")
			}
		})
	})
}

func TestExpiringTokenSkipped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := testOptions()
		o.QueueMax = 0
		refreshes := make(chan string, 4)
		o.OnNeedsRefresh = func(id string) { refreshes <- id }
		p := New(o)
		a := accountAt("A", time.Now())
		p.Upsert(a)
		acquire(t, p, "key").Release(0)
		a.AccessExp = time.Now().Add(30 * time.Second)
		a.CredVersion++
		p.Upsert(a)
		b := accountAt("B", time.Now())
		b.AccessExp = time.Now().Add(time.Minute)
		p.Upsert(b)
		for range 2 {
			l := acquire(t, p, "key")
			if l.AccountID != "B" {
				t.Fatal("handed out token inside 60s refresh window")
			}
			l.Release(0)
		}
		synctest.Wait()
		if len(refreshes) != 1 || <-refreshes != "A" {
			t.Fatal("expected one refresh for A")
		}
	})
	t.Run("expiry during lease", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			o := testOptions()
			o.DefaultCap, o.QueueWait = 1, time.Minute
			refreshes := make(chan string, 1)
			o.OnNeedsRefresh = func(id string) { refreshes <- id }
			p := New(o)
			a := accountAt("A", time.Now())
			a.AccessExp = time.Now().Add(time.Minute)
			p.Upsert(a)
			l := acquire(t, p, "")
			w := queued(t, p, t.Context(), 1)
			time.Sleep(time.Second)
			l.Release(0)
			synctest.Wait()
			if p.Stats().Waiting != 1 || len(refreshes) != 1 || <-refreshes != "A" {
				t.Fatal("expiring token reached queue head")
			}
			p.UpdateToken("A", "rotated", "", time.Now().Add(time.Hour), 2)
			l = handed(t, w)
			if l.AccessToken != "rotated" {
				t.Fatal("queue head got old credentials")
			}
			l.Release(0)
		})
	})
}

func TestUpdateTokenRestoresFree(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := New(testOptions())
		a := accountAt("A", time.Now())
		a.AccessExp = time.Now()
		p.Upsert(a)
		first := queued(t, p, t.Context(), 1)
		second := queued(t, p, t.Context(), 2)
		exp := time.Now().Add(2 * time.Hour)
		if !p.UpdateToken("A", "new-test-access", "new-test-refresh", exp, 2) {
			t.Fatal("existing account rejected refresh")
		}
		var leases []*Lease
		for _, ch := range []<-chan acquireResult{first, second} {
			l := handed(t, ch)
			leases = append(leases, l)
			if l.AccountID != "A" || l.AccessToken != "new-test-access" {
				t.Fatal("waiter did not get refreshed credentials")
			}
		}
		refresh, version, ok := p.Credentials("A")
		s := snapshot(t, p, "A")
		if !ok || refresh != "new-test-refresh" || version != 2 || !s.AccessExp.Equal(exp) || !s.RefreshedAt.Equal(time.Now()) {
			t.Fatal("credential rotation not reflected in pool")
		}
		for _, l := range leases {
			l.Release(0)
		}
		a.CredVersion = 4
		a.RefreshToken = "reimported-test-refresh"
		p.Upsert(a)
		p.UpdateToken("A", "", "", exp, 3) // delayed completion from before the import
		refresh, version, ok = p.Credentials("A")
		if !ok || version != 4 || refresh != a.RefreshToken {
			t.Fatalf("late refresh replaced imported version 4 with %d", version)
		}
	})
}

func TestRemoveWhileLeased(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := New(testOptions())
		a := accountAt("A", time.Now())
		p.Upsert(a)
		old := acquire(t, p, "")
		p.Remove("A")
		if p.Stats() != (Stats{}) || p.UpdateToken("A", "", "", time.Now(), 2) {
			t.Fatalf("removed account remains: %+v", p.Stats())
		}
		if _, ok := p.FindByIdentity(a.Identity); ok {
			t.Fatal("removed identity still indexed")
		}
		p.Upsert(a)
		fresh := acquire(t, p, "")
		old.Release(100)
		if s := snapshot(t, p, "A"); s.Inflight != 1 || s.RecentTokens != 0 {
			t.Fatalf("old lease affected replacement: %+v", s)
		}
		p.Remove("A")
		fresh.Release(0)
		if p.Stats() != (Stats{}) {
			t.Fatalf("release resurrected account: %+v", p.Stats())
		}
	})
}

func TestDisableWhileLeased(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := testOptions()
		o.QueueMax = 0
		p := New(o)
		a := accountAt("A", time.Now())
		p.Upsert(a)
		l := acquire(t, p, "key")
		p.SetDisabled("A", true)
		p.Report("A", Outcome{Kind: Network})
		p.MarkNeedsLogin("A", "late failure")
		l.Release(0)
		if !p.UpdateToken("A", "fresh-access", "fresh-refresh", time.Now().Add(time.Hour), 2) || p.Stats() != (Stats{Disabled: 1}) {
			t.Fatalf("disabled account rejected refreshed credentials or changed state: %+v", p.Stats())
		}
		if refresh, version, ok := p.Credentials("A"); !ok || refresh != "fresh-refresh" || version != 2 {
			t.Fatalf("disabled account did not retain refreshed credentials: refresh=%q version=%d ok=%t", refresh, version, ok)
		}
		overloaded(t, p)
		p.SetDisabled("A", false)
		l = acquire(t, p, "key")
		a.Cap, a.Identity, a.Name = 1, "new-subject", "Zulu"
		p.Upsert(a)
		overloaded(t, p)
		if _, ok := p.FindByIdentity("subject-A"); ok {
			t.Fatal("old identity remained after upsert")
		}
		if id, ok := p.FindByIdentity("new-subject"); !ok || id != "A" {
			t.Fatal("new identity missing")
		}
		p.SetCap("A", 0)
		p.Upsert(accountAt("B", time.Now()))
		next := acquire(t, p, "key")
		if next.AccountID != "A" || snapshot(t, p, "A").Inflight != 2 {
			t.Fatal("upsert lost inflight or sticky binding")
		}
		next.Release(0)
		l.Release(0)
		rows, total := p.List(ListFilter{State: "active", Offset: 1, Limit: 1})
		if total != 2 || len(rows) != 1 || rows[0].Name != "Zulu" {
			t.Fatalf("sorted page: %+v total=%d", rows, total)
		}
		rows, total = p.List(ListFilter{Query: "SUBJECT-b"})
		if total != 1 || len(rows) != 1 || rows[0].ID != "B" {
			t.Fatalf("identity query: %+v total=%d", rows, total)
		}
	})
	t.Run("disabled account accepts refresh", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			o := testOptions()
			o.QueueMax = 0
			urgent := make(chan string, 2)
			o.OnNeedsRefresh = func(id string) { urgent <- id }
			p := New(o)
			p.Upsert(accountAt("A", time.Now()))
			p.Report("A", Outcome{Kind: Unauthorized})
			if <-urgent != "A" {
				t.Fatal("missing initial refresh")
			}
			p.SetDisabled("A", true)
			if !p.UpdateToken("A", "fresh-access", "fresh-refresh", time.Now().Add(time.Hour), 2) {
				t.Fatal("disabled account rejected refreshed credentials")
			}
			if refresh, version, ok := p.Credentials("A"); !ok || refresh != "fresh-refresh" || version != 2 {
				t.Fatalf("disabled account did not retain refreshed credentials: refresh=%q version=%d ok=%t", refresh, version, ok)
			}
			p.SetDisabled("A", false)
			lease := acquire(t, p, "")
			if lease.AccessToken != "fresh-access" || snapshot(t, p, "A").State != Active {
				t.Fatalf("reenabled account did not serve refreshed credentials: lease=%+v", lease)
			}
			lease.Release(0)
			synctest.Wait()
			if len(urgent) != 0 {
				t.Fatalf("freshly refreshed account requested another refresh: %d", len(urgent))
			}
		})
	})
}
