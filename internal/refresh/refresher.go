package refresh

import (
	"bytes"
	"container/heap"
	"context"
	"errors"
	"log/slog"
	"math/rand"
	"slices"
	"sync"
	"time"

	"factorypool/internal/pool"
	"factorypool/internal/store"
	"factorypool/internal/vault"
)

// CredStore verifies guarded writes by reading back the same account. Requiring
// both methods makes incomplete store adapters fail at compile time.
type CredStore interface {
	SaveCred(ctx context.Context, id string, cred []byte, version, accessExp, refreshedAt int64) error
	LoadAccount(ctx context.Context, id string) (store.AccountRow, error)
}

type stateWriter interface {
	PatchAccount(context.Context, string, store.AccountPatch) error
}

type loginStateWriter interface {
	RestoreRefreshLogin(context.Context, string, int64, string, string, string) (bool, error)
}

type Options struct {
	DataDir     string
	Concurrency int
	Rate        float64
	Lead        time.Duration
	Paused      bool
	Now         func() time.Time
	Seed        int64
	Log         *slog.Logger
}

type flight struct {
	done chan struct{}
	err  error
}

type entry struct {
	id                string
	due               time.Time
	index             int
	backoff           time.Duration
	flight            *flight
	urgent, forgotten bool
	urgentVersion     int64
	// Serialize writing/verifying/publishing new rotations and pending retries.
	writeMu sync.Mutex
}

type deadlines []*entry

func (h deadlines) Len() int           { return len(h) }
func (h deadlines) Less(i, j int) bool { return h[i].due.Before(h[j].due) }
func (h deadlines) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *deadlines) Push(x any) {
	e := x.(*entry)
	e.index = len(*h)
	*h = append(*h, e)
}
func (h *deadlines) Pop() any {
	last := len(*h) - 1
	e := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	e.index = -1
	return e
}

type write struct {
	blob     []byte
	version  int64
	exp, at  time.Time
	previous string // Detect a competing metadata write that kept the consumed token.
}

type Refresher struct {
	o       *OAuth
	p       *pool.Pool
	s       CredStore
	v       *vault.Vault
	opt     Options
	limiter tokenBucket
	slots   chan struct{}

	mu              sync.Mutex
	rng             *rand.Rand
	queue           deadlines
	entries         map[string]*entry
	pending         map[*entry]*write
	unspilled       map[*entry]bool
	counts          map[string]int64
	paused, stopped bool
	stop            chan struct{}
	wake            chan struct{}
	wg              sync.WaitGroup
}

func New(o *OAuth, p *pool.Pool, s CredStore, v *vault.Vault, opt Options) *Refresher {
	if opt.DataDir == "" {
		opt.DataDir = "./data"
	}
	if opt.Now == nil {
		opt.Now = time.Now
	}
	if opt.Log == nil {
		opt.Log = slog.Default()
	}
	if opt.Concurrency <= 0 {
		opt.Concurrency = 8
	}
	if opt.Rate <= 0 {
		opt.Rate = 5
	}
	capacity := float64(opt.Concurrency)
	return &Refresher{
		o: o, p: p, s: s, v: v, opt: opt, paused: opt.Paused,
		limiter:   tokenBucket{rate: opt.Rate, capacity: capacity, tokens: capacity, last: opt.Now(), now: opt.Now},
		slots:     make(chan struct{}, opt.Concurrency),
		rng:       rand.New(rand.NewSource(opt.Seed)),
		entries:   make(map[string]*entry),
		pending:   make(map[*entry]*write),
		unspilled: make(map[*entry]bool),
		counts:    map[string]int64{"success": 0, "invalid_grant": 0, "uncertain": 0, "persist_failed": 0, "spill_failed": 0},
		wake:      make(chan struct{}, 1),
		stop:      make(chan struct{}),
	}
}

func (r *Refresher) signal() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (r *Refresher) entryLocked(id string) *entry {
	e := r.entries[id]
	if e == nil {
		e = &entry{id: id, index: -1}
		r.entries[id] = e
	}
	return e
}

func (r *Refresher) queueLocked(e *entry, due time.Time) {
	e.due = due
	if e.index < 0 {
		heap.Push(&r.queue, e)
	} else {
		heap.Fix(&r.queue, e.index)
	}
	r.signal()
}

func (r *Refresher) deadline(exp time.Time) time.Time {
	now := r.opt.Now()
	life := exp.Sub(now)
	if life <= r.opt.Lead {
		return now.Add(time.Duration(r.rng.Int63n(int64(time.Minute))))
	}
	jitter := time.Duration(r.rng.Int63n(int64(life/10) + 1))
	return exp.Add(-r.opt.Lead - jitter)
}

func (r *Refresher) Schedule(id string, exp time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return
	}
	e := r.entryLocked(id)
	e.forgotten = false
	if !e.urgent && e.flight == nil {
		r.queueLocked(e, r.deadline(exp))
	}
}

func (r *Refresher) Urgent(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return
	}
	_, version, ok := r.p.Credentials(id)
	if !ok {
		return
	}
	e := r.entryLocked(id)
	e.urgent, e.urgentVersion = true, version
	if e.flight == nil && !e.forgotten {
		r.queueLocked(e, r.opt.Now())
	}
}

// Forget is used on account removal. If the row vanished before the stale
// pool entry, retire that entry too. MarkNeedsLogin does not invoke Urgent.
func (r *Refresher) forgetLocked(e *entry) {
	if e.urgent {
		r.p.MarkNeedsLogin(e.id, "账号已移出续期队列")
	}
	if e.index >= 0 {
		heap.Remove(&r.queue, e.index)
	}
	e.forgotten, e.urgent = true, false
	e.backoff = 0
	if e.flight == nil && r.pending[e] == nil && r.entries[e.id] == e {
		delete(r.entries, e.id)
	}
	r.signal()
}

func (r *Refresher) Forget(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e := r.entries[id]; e != nil {
		r.forgetLocked(e)
	}
}

func (r *Refresher) Resume() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.paused = false
	r.signal()
}
func (r *Refresher) Paused() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.paused
}
func (r *Refresher) Unpersisted() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.pending)
}

// Counts returns a detached snapshot of observed refresh and persistence results.
// An uncertain request can also contribute success or invalid_grant after its
// retry. Persistence failures count each attempt, and a verified pending recovery
// counts as success.
func (r *Refresher) Counts() map[string]int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	counts := make(map[string]int64, len(r.counts))
	for result, count := range r.counts {
		counts[result] = count
	}
	return counts
}

func (r *Refresher) startLocked(e *entry, slotReserved bool) *flight {
	if e.index >= 0 {
		heap.Remove(&r.queue, e.index)
	}
	f := &flight{done: make(chan struct{})}
	e.flight = f
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		if !slotReserved {
			select {
			case r.slots <- struct{}{}:
			case <-r.stop:
				r.finish(e, f, rotation{err: errStopped})
				return
			}
		}
		result := r.rotate(e)
		r.finish(e, f, result)
		<-r.slots
		r.signal()
	}()
	return f
}

func (r *Refresher) RefreshNow(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	if r.paused || r.stopped {
		r.mu.Unlock()
		return errors.New("refresh is paused or stopped")
	}
	e := r.entryLocked(id)
	f := e.flight
	if f == nil {
		f = r.startLocked(e, false)
	}
	r.mu.Unlock()
	// The caller owns the wait. The refresher owns the rotation and commit.
	select {
	case <-f.done:
		return f.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// dispatch starts due work only while there is room in the worker pool.
func (r *Refresher) dispatch(ctx context.Context) (delay time.Duration, timed bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for !r.paused && len(r.queue) > 0 && ctx.Err() == nil {
		e := r.queue[0]
		delay = e.due.Sub(r.opt.Now())
		if delay > 0 {
			return delay, true
		}
		if len(r.pending) > 0 && !e.urgent {
			r.queueLocked(e, r.opt.Now().Add(5*time.Second))
			continue
		}
		select {
		case r.slots <- struct{}{}:
			r.startLocked(e, true)
		default:
			return 0, false
		}
	}
	return 0, false
}

func (r *Refresher) Run(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for ctx.Err() == nil {
		var due <-chan time.Time
		if delay, timed := r.dispatch(ctx); timed {
			timer.Reset(delay)
			due = timer.C
		}
		select {
		case <-ctx.Done():
		case <-r.wake:
		case <-due:
		case <-ticker.C:
			r.retryPending(ctx)
		}
	}
	// Close admission under the same mutex as WaitGroup.Add.
	r.mu.Lock()
	r.stopped = true
	close(r.stop)
	r.mu.Unlock()
	r.wg.Wait()
	// Keep already sealed rotations available for startup replay after a
	// bounded final commit attempt. Caller cancellation never discards pending.
	shutdown, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for r.Unpersisted() > 0 {
		r.retryPending(shutdown)
		if r.Unpersisted() == 0 {
			break
		}
		select {
		case <-shutdown.Done():
			r.mu.Lock()
			ids := make([]string, 0, len(r.pending))
			for e := range r.pending {
				ids = append(ids, e.id)
			}
			r.mu.Unlock()
			slices.Sort(ids)
			r.opt.Log.Error("shutdown left credential persistence pending", "account_ids", ids)
			return
		case <-time.After(5 * time.Second):
		}
	}
}

type rotation struct {
	exp     time.Time // Nonzero once a usable generation has been published.
	version int64     // Consumed generation (for detecting a late urgent callback).
	reason  string
	err     error
}

var errStopped = errors.New("refresher stopped")
var ErrNoRefreshToken = errors.New("refresh token unavailable")

// Recheck after a rate wait because shutdown or another account's persistence
// failure can occur while this flight is queued.
func (r *Refresher) rotationBlocked(e *entry) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return errStopped
	}
	if r.pending[e] != nil || len(r.unspilled) > 0 || (len(r.pending) > 0 && !e.urgent) {
		return errors.New("credential persistence pending")
	}
	return nil
}

func (r *Refresher) request(e *entry, old string) (TokenSet, error) {
	if err := r.rotationBlocked(e); err != nil {
		return TokenSet{}, err
	}
	if !r.limiter.wait(r.stop) {
		return TokenSet{}, errStopped
	}
	if err := r.rotationBlocked(e); err != nil {
		return TokenSet{}, err
	}
	return r.o.Refresh(context.Background(), old)
}

func (r *Refresher) rotate(e *entry) rotation {
	e.writeMu.Lock()
	defer e.writeMu.Unlock()
	old, version, ok := r.p.Credentials(e.id)
	result := rotation{version: version}
	if !ok {
		result.err = store.ErrNotFound
		return result
	}
	if old == "" {
		result.err = ErrNoRefreshToken
		return result
	}
	ts, err := r.request(e, old)
	var uncertain *UncertainError
	if errors.As(err, &uncertain) {
		r.mu.Lock()
		r.counts["uncertain"]++
		r.mu.Unlock()
		timer := time.NewTimer(2 * time.Second)
		select {
		case <-r.stop:
			timer.Stop()
			result.err = errStopped
			return result
		case <-timer.C:
		}
		ts, err = r.request(e, old)
		if errors.Is(err, ErrInvalidGrant) {
			result.reason = "续期结果不确定，令牌已失效，请重新登录"
		}
	}
	if err != nil {
		result.err = err
		// A re-import may have replaced the generation whose refresh failed.
		if _, current, ok := r.p.Credentials(e.id); ok && current != version {
			if snap, ok := r.p.Get(e.id); ok {
				result.exp = snap.AccessExp
			}
			return result
		}
		if result.reason == "" && errors.Is(err, ErrInvalidGrant) {
			result.reason = "刷新令牌已失效"
		}
		return result
	}
	w := &write{blob: SealCred(r.v, e.id, ts.Access, ts.Refresh), version: version + 1, exp: ts.Expires, at: r.opt.Now(), previous: old}
	result.exp, result.err = r.persist(context.Background(), e, w)
	return result
}

// saveVerified reconciles a guard rejection with the durable winner. It also
// handles a retry of an earlier write whose commit outcome was unknown.
func (r *Refresher) saveVerified(ctx context.Context, e *entry, w *write) (*write, error) {
	id := e.id
	for {
		// Reconciliation may replace the generation just before ctx expires.
		// Preserve that winner on disk before returning it to pending.
		spillErr := r.spill(id, w)
		r.mu.Lock()
		if spillErr != nil {
			r.unspilled[e] = true
			r.counts["spill_failed"]++
		} else {
			delete(r.unspilled, e)
		}
		r.mu.Unlock()
		if spillErr != nil {
			r.opt.Log.Error("could not spill sealed credentials", "account_id", id, "error", spillErr)
		}
		if err := ctx.Err(); err != nil {
			return w, err
		}
		if err := r.s.SaveCred(ctx, id, w.blob, w.version, w.exp.Unix(), w.at.Unix()); err != nil {
			return w, err
		}
		row, err := r.s.LoadAccount(ctx, id)
		if err != nil {
			return w, err
		}
		if row.CredVersion < w.version {
			return w, errors.New("credential write unconfirmed")
		}
		_, rt, err := OpenCred(r.v, id, row.Cred)
		if err != nil {
			return w, err
		}
		matched := row.CredVersion == w.version && bytes.Equal(row.Cred, w.blob)
		if !matched && rt == w.previous {
			// The competing writer retained the token the upstream just consumed.
			w.version = row.CredVersion + 1
			continue
		}
		winner := w
		if !matched {
			winner = &write{blob: row.Cred, version: row.CredVersion, exp: time.Unix(row.AccessExp, 0), at: time.Unix(row.RefreshedAt, 0)}
		}
		current, version, ok := r.p.Credentials(id)
		if ok && version == winner.version && current != rt {
			// During an outage we may have provisionally published the losing
			// generation. Advance the durable winner before replacing that copy.
			winner.version++
			w = winner
			continue
		}
		return winner, nil
	}
}

// persist runs with e.writeMu held. Only a verified write clears pending.
func (r *Refresher) persist(ctx context.Context, e *entry, w *write) (time.Time, error) {
	saved, err := r.saveVerified(ctx, e, w)
	if errors.Is(err, store.ErrNotFound) {
		if err := r.removeSpill(e.id); err != nil {
			r.opt.Log.Error("could not remove deleted account spill", "account_id", e.id)
		}
		r.mu.Lock()
		delete(r.pending, e)
		delete(r.unspilled, e)
		r.mu.Unlock()
		return time.Time{}, store.ErrNotFound
	}
	if err == nil {
		err = r.removeSpill(e.id)
	}
	if err != nil {
		r.opt.Log.Error("credential persistence pending", "account_id", e.id)
		err = errors.New("credential persistence pending")
	}
	a, rt, openErr := OpenCred(r.v, e.id, saved.blob)
	if openErr != nil {
		return time.Time{}, errors.New("invalid sealed rotation")
	}
	r.mu.Lock()
	if err != nil {
		r.pending[e] = saved
		r.counts["persist_failed"]++
	} else {
		delete(r.pending, e)
		delete(r.unspilled, e)
		r.counts["success"]++
	}
	r.mu.Unlock()
	if !r.p.UpdateToken(e.id, a, rt, saved.exp, saved.version) {
		return time.Time{}, store.ErrNotFound
	}
	if err == nil {
		snap, ok := r.p.Get(e.id)
		if ok && snap.RefreshLoginRequired() {
			if waitErr := r.p.WaitStateChanges(ctx); waitErr != nil {
				return time.Time{}, waitErr
			}
			snap, ok = r.p.Get(e.id)
			if ok && snap.RefreshLoginRequired() {
				state := pool.Active.String()
				if snap.State == pool.Disabled {
					state = pool.Disabled.String()
				}
				writer, ok := r.s.(loginStateWriter)
				if !ok {
					return time.Time{}, errors.New("login state persistence unavailable")
				}
				changed, patchErr := writer.RestoreRefreshLogin(ctx, e.id, saved.version, snap.StoredState(), snap.LastError, state)
				if patchErr != nil {
					return time.Time{}, errors.New("login state persistence failed")
				}
				if changed {
					r.p.RestoreRefreshLogin(e.id, saved.version)
				}
			}
		}
	}
	snap, ok := r.p.Get(e.id)
	if !ok {
		return time.Time{}, store.ErrNotFound
	}
	return snap.AccessExp, err
}

func (r *Refresher) retryPending(ctx context.Context) {
	r.mu.Lock()
	entries := make([]*entry, 0, len(r.pending))
	for e := range r.pending {
		entries = append(entries, e)
	}
	r.mu.Unlock()
	for _, e := range entries {
		if ctx.Err() != nil {
			return
		}
		e.writeMu.Lock()
		r.mu.Lock()
		w := r.pending[e]
		r.mu.Unlock()
		if w != nil {
			exp, err := r.persist(ctx, e, w)
			r.mu.Lock()
			if errors.Is(err, store.ErrNotFound) || e.forgotten {
				r.forgetLocked(e)
			} else if err == nil && e.index < 0 && e.flight == nil {
				delete(r.entries, e.id)
			} else if err == nil && e.index >= 0 && e.backoff == 0 && !e.urgent {
				r.queueLocked(e, r.deadline(exp))
			}
			r.mu.Unlock()
		}
		e.writeMu.Unlock()
	}
}

func (r *Refresher) finish(e *entry, f *flight, result rotation) {
	r.mu.Lock()
	if errors.Is(result.err, ErrInvalidGrant) {
		r.counts["invalid_grant"]++
	}
	switch {
	case e.forgotten || errors.Is(result.err, store.ErrNotFound):
		r.forgetLocked(e)
	case !result.exp.IsZero():
		e.backoff = 0
		if e.urgent && e.urgentVersion > result.version {
			// UpdateToken can synchronously signal stale for the NEW generation.
			r.queueLocked(e, r.opt.Now())
		} else {
			e.urgent = false
			r.queueLocked(e, r.deadline(result.exp))
		}
	default:
		if result.reason != "" {
			r.mu.Unlock()
			r.markLogin(e.id, result.reason)
			r.mu.Lock()
			// Pending is independent of scheduling. Even an invalid grant must
			// not discard a previous rotation still waiting to be committed.
			if e.index >= 0 {
				heap.Remove(&r.queue, e.index)
			}
			e.urgent = false
			e.backoff = 0
		} else {
			e.backoff = min(max(time.Minute, 2*e.backoff), 15*time.Minute)
			r.queueLocked(e, r.opt.Now().Add(e.backoff))
		}
	}
	e.flight = nil
	if e.index < 0 && r.pending[e] == nil && r.entries[e.id] == e {
		delete(r.entries, e.id)
	}
	f.err = result.err
	close(f.done)
	r.mu.Unlock()
}

func (r *Refresher) markLogin(id, reason string) {
	r.p.MarkNeedsLogin(id, reason)
	snap, ok := r.p.Get(id)
	if !ok || snap.State != pool.NeedsLogin {
		return
	}
	writer, ok := r.s.(stateWriter)
	state := pool.NeedsLogin.String()
	if !ok || writer.PatchAccount(context.Background(), id, store.AccountPatch{State: &state, LastError: &reason}) != nil {
		r.opt.Log.Error("could not persist login state", "account_id", id)
	}
}
