// Package pool schedules leases on an in-memory set of Factory accounts.
package pool

import (
	"container/list"
	"context"
	"errors"
	"math/rand"
	"sync"
	"time"
)

type Options struct {
	DefaultCap     int
	QueueWait      time.Duration
	QueueMax       int
	StickyTTL      time.Duration
	StickyMax      int
	QuotaCooldown  func() time.Duration
	Now            func() time.Time
	Seed           int64
	OnNeedsRefresh func(id string)
	// OnStateChange receives ordered, best-effort notifications outside the
	// pool lock. The consumer should return promptly.
	OnStateChange func(Snapshot)
}

type Pool struct {
	mu         sync.Mutex
	opts       Options
	rng        *rand.Rand
	accounts   map[string]*account
	byIdentity map[string]string
	free       []*account
	pos        map[string]int
	sticky     stickyLRU
	waiters    list.List
	cooldowns  cooldownHeap
	pending    *pendingCooldown
	expiring   bool
	changes    list.List
	counts     [4]int
	inflight   int
}

type Lease struct {
	AccountID, AccessToken string
	credentialVersion      int64
	claim                  *reservation
}

// Copies of the public lease share one reservation.
type reservation struct {
	pool    *Pool
	account *account // cleared on release under pool.mu
}

type waiter struct {
	key      string
	excluded map[string]bool
	element  *list.Element // nil once the handoff commits under the mutex
	ready    chan struct{}
	lease    *Lease
}

var ErrOverloaded = errors.New("account pool overloaded")

func New(o Options) *Pool {
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.DefaultCap <= 0 {
		o.DefaultCap = 2
	}
	if o.QuotaCooldown == nil {
		o.QuotaCooldown = func() time.Duration { return time.Hour }
	}
	return &Pool{
		opts: o, rng: rand.New(rand.NewSource(o.Seed)),
		accounts: make(map[string]*account), byIdentity: make(map[string]string),
		pos:    make(map[string]int),
		sticky: stickyLRU{byKey: make(map[string]*list.Element), ttl: o.StickyTTL, max: o.StickyMax},
	}
}

func (p *Pool) syncFree(a *account) {
	i, found := p.pos[a.ID]
	if a.State == Active && !a.stale && a.inflight < a.Cap {
		if !found {
			p.pos[a.ID] = len(p.free)
			p.free = append(p.free, a)
		}
	} else if found {
		p.removeFree(a.ID, i)
	}
}

func (p *Pool) removeFree(id string, i int) {
	last := len(p.free) - 1
	moved := p.free[last]
	p.free[i] = moved
	p.pos[moved.ID] = i
	p.free[last] = nil
	p.free = p.free[:last]
	delete(p.pos, id)
}

// Draw distinct candidates when two are available. Exclusions can cost
// additional draws, but never a scan of the free set.
func (p *Pool) pickPair(excluded map[string]bool, now time.Time, budget *int) *account {
	n := len(p.free)
	if n == 0 {
		return nil
	}
	i := p.rng.Intn(n)
	var first *account
	for draws := 1; *budget > 0; draws++ {
		*budget--
		a := p.free[i]
		if !excluded[a.ID] {
			if first != nil && a != first {
				if a.inflight < first.inflight || (a.inflight == first.inflight && a.usageAt(now) < first.usageAt(now)) {
					return a
				}
				return first
			}
			first = a
		}
		if n == 1 || (n == 2 && draws == 2) || *budget == 0 {
			break
		}
		next := p.rng.Intn(n - 1)
		if next >= i {
			next++
		}
		i = next
	}
	return first
}

func (p *Pool) markStale(a *account, refreshes *[]string) {
	if !a.stale {
		a.stale = true
		p.syncFree(a)
		*refreshes = append(*refreshes, a.ID)
	}
}

func (p *Pool) notifyRefresh(ids []string) {
	if p.opts.OnNeedsRefresh != nil {
		for _, id := range ids {
			p.opts.OnNeedsRefresh(id)
		}
	}
}

func (p *Pool) choose(preferred *account, key string, excluded map[string]bool, now time.Time, refreshes *[]string) *account {
	if preferred == nil || excluded[preferred.ID] {
		preferred = nil
		if key != "" {
			id := p.sticky.get(key, now)
			if i, ok := p.pos[id]; ok && !excluded[id] {
				preferred = p.free[i]
			}
		}
	}
	budget := 8
	for budget > 0 {
		a := preferred
		preferred = nil
		if a == nil {
			a = p.pickPair(excluded, now, &budget)
		}
		if a == nil {
			break
		}
		if a.AccessExp.Sub(now) >= time.Minute {
			return a
		}
		p.markStale(a, refreshes)
	}
	return nil
}

func (p *Pool) grant(a *account, key string, now time.Time) *Lease {
	a.inflight++
	p.inflight++
	p.syncFree(a)
	p.sticky.set(key, a.ID, now)
	return &Lease{
		AccountID: a.ID, AccessToken: a.AccessToken,
		credentialVersion: a.CredVersion, claim: &reservation{p, a},
	}
}

// Reserve one slot for the first eligible waiter before unlocking. Its
// receiver passes the turn to the next waiter if more slots are available.
func (p *Pool) serveHead(preferred *account, now time.Time, refreshes *[]string) {
	for e, examined := p.waiters.Front(), 0; e != nil && examined < 8; examined++ {
		next := e.Next()
		w := e.Value.(*waiter)
		if preferred != nil && w.excluded[preferred.ID] {
			e = next
			continue
		}
		if a := p.choose(preferred, w.key, w.excluded, now, refreshes); a != nil {
			p.waiters.Remove(e)
			w.element = nil
			w.lease = p.grant(a, w.key, now)
			close(w.ready)
			return
		}
		e = next
	}
}

func (p *Pool) offer(a *account, now time.Time, refreshes *[]string) {
	p.syncFree(a)
	if _, ok := p.pos[a.ID]; ok {
		p.serveHead(a, now, refreshes)
	}
}

func (p *Pool) Acquire(ctx context.Context, stickyKey string, exclude []string) (*Lease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var excluded map[string]bool
	if len(exclude) != 0 {
		excluded = make(map[string]bool, len(exclude))
		for _, id := range exclude {
			excluded[id] = true
		}
	}

	now := p.opts.Now()
	var refreshes []string
	p.mu.Lock()
	if a := p.choose(nil, stickyKey, excluded, now, &refreshes); a != nil {
		l := p.grant(a, stickyKey, now)
		p.mu.Unlock()
		p.notifyRefresh(refreshes)
		return l, nil
	}
	if p.waiters.Len() >= p.opts.QueueMax || p.opts.QueueWait <= 0 {
		p.mu.Unlock()
		p.notifyRefresh(refreshes)
		return nil, ErrOverloaded
	}
	w := &waiter{key: stickyKey, excluded: excluded, ready: make(chan struct{})}
	w.element = p.waiters.PushBack(w)
	p.mu.Unlock()

	timer := time.NewTimer(p.opts.QueueWait)
	defer timer.Stop()
	p.notifyRefresh(refreshes)
	var err error
	select {
	case <-w.ready:
	case <-ctx.Done():
		err = ctx.Err()
	case <-timer.C:
		err = ErrOverloaded
	}

	now = p.opts.Now()
	refreshes = nil
	p.mu.Lock()
	// A committed handoff wins a race with cancellation. Its lease must be
	// returned so its slot can eventually be released.
	l := w.lease
	passTurn := l != nil || w.element == p.waiters.Front()
	if l != nil {
		err = nil
	} else {
		p.waiters.Remove(w.element)
		w.element = nil
	}
	if passTurn {
		p.serveHead(nil, now, &refreshes)
	}
	p.mu.Unlock()
	p.notifyRefresh(refreshes)
	return l, err
}

func (l *Lease) Release(tokens int64) {
	if l == nil || l.claim == nil {
		return
	}
	p := l.claim.pool
	now := p.opts.Now()
	var refreshes []string
	p.mu.Lock()
	a := l.claim.account
	l.claim.account = nil
	if a != nil && p.accounts[a.ID] == a {
		a.inflight--
		p.inflight--
		a.recent = a.usageAt(now) + float64(tokens)
		if now.After(a.usedAt) {
			a.usedAt = now
		}
		p.offer(a, now, &refreshes)
	}
	p.mu.Unlock()
	p.notifyRefresh(refreshes)
}
