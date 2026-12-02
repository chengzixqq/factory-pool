package pool

import (
	"container/heap"
	"context"
	"time"
)

type OutcomeKind uint8

const (
	OK OutcomeKind = iota
	Unauthorized
	Forbidden
	RateLimited
	Quota
	ServerError
	Network
)

type Outcome struct {
	Kind       OutcomeKind
	RetryAfter time.Duration
	Message    string
}

type cooldown struct {
	until time.Time
	id    string
}

type cooldownHeap []cooldown

func (h cooldownHeap) Len() int           { return len(h) }
func (h cooldownHeap) Less(i, j int) bool { return h[i].until.Before(h[j].until) }
func (h cooldownHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *cooldownHeap) Push(x any)        { *h = append(*h, x.(cooldown)) }
func (h *cooldownHeap) Pop() any {
	last := len(*h) - 1
	c := (*h)[last]
	(*h)[last] = cooldown{}
	*h = (*h)[:last]
	return c
}

// Producers publish in O(1). Only the current expiry pass touches the heap.
type pendingCooldown struct {
	cooldown
	next *pendingCooldown
}

func (p *Pool) scheduleCooldown(a *account) {
	p.pending = &pendingCooldown{cooldown{a.CooldownUntil, a.ID}, p.pending}
}

func (p *Pool) Report(id string, o Outcome) {
	p.report(id, o, nil)
}

func (l *Lease) Report(o Outcome) {
	if l == nil || l.claim == nil {
		return
	}
	l.claim.pool.report(l.AccountID, o, &l.credentialVersion)
}

func (p *Pool) report(id string, o Outcome, credentialVersion *int64) {
	now := p.opts.Now()
	delay := o.RetryAfter
	if o.Kind == Quota && delay <= 0 {
		delay = p.opts.QuotaCooldown()
	}
	var refreshes []string
	p.mu.Lock()
	a := p.accounts[id]
	if a == nil {
		p.mu.Unlock()
		return
	}
	if o.Kind == OK {
		a.fails429 = 0
		p.mu.Unlock()
		return
	}
	if a.State == Disabled || a.State == NeedsLogin {
		p.mu.Unlock()
		return
	}
	if credentialVersion != nil && *credentialVersion < a.CredVersion && (o.Kind == Unauthorized || o.Kind == Forbidden) {
		p.mu.Unlock()
		return
	}
	switch o.Kind {
	case Unauthorized:
		if now.Sub(a.RefreshedAt) < 5*time.Minute {
			p.setState(a, NeedsLogin, time.Time{}, o.Message, now)
		} else {
			p.markStale(a, &refreshes)
			p.setState(a, a.State, a.CooldownUntil, o.Message, now)
		}
	case Forbidden:
		p.setState(a, NeedsLogin, time.Time{}, o.Message, now)
	case RateLimited:
		if delay <= 0 {
			// Six doublings already exceed the 30-minute ceiling.
			delay = min(30*time.Second<<min(a.fails429, 6), 30*time.Minute)
		}
		a.fails429++
		p.setState(a, Cooling, now.Add(delay), o.Message, now)
	case Quota:
		p.setState(a, Cooling, now.Add(delay), o.Message, now)
	case ServerError:
		p.setState(a, Cooling, now.Add(30*time.Second), o.Message, now)
	case Network:
		p.setState(a, Cooling, now.Add(10*time.Second), o.Message, now)
	}
	p.mu.Unlock()
	p.notifyRefresh(refreshes)
}

func (p *Pool) expireCooldowns() {
	now := p.opts.Now()
	p.mu.Lock()
	if p.expiring {
		p.mu.Unlock()
		return
	}
	p.expiring = true
	pending := p.pending
	p.pending = nil
	p.mu.Unlock()

	for c := pending; c != nil; c = c.next {
		heap.Push(&p.cooldowns, c.cooldown)
	}
	for len(p.cooldowns) != 0 && !p.cooldowns[0].until.After(now) {
		c := heap.Pop(&p.cooldowns).(cooldown)
		var refreshes []string
		p.mu.Lock()
		a := p.accounts[c.id]
		if a != nil && a.State == Cooling && a.CooldownUntil.Equal(c.until) {
			p.setState(a, Active, time.Time{}, a.LastError, now)
			p.offer(a, now, &refreshes)
		}
		p.mu.Unlock()
		p.notifyRefresh(refreshes)
	}
	p.mu.Lock()
	p.expiring = false
	p.mu.Unlock()
}

func (p *Pool) Run(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.expireCooldowns()
		}
	}
}
