package pool

import (
	"context"
	"math"
	"slices"
	"sort"
	"strings"
	"time"
)

type State uint8

const (
	Active State = iota
	Cooling
	NeedsLogin
	Disabled
)

func (s State) String() string {
	switch s {
	case Active:
		return "active"
	case Cooling:
		return "cooling"
	case NeedsLogin:
		return "needs_login"
	case Disabled:
		return "disabled"
	default:
		return "unknown"
	}
}

type AccountInit struct {
	ID, Name, Identity                    string
	State                                 State
	Cap                                   int
	AccessToken, RefreshToken             string
	AccessExp, RefreshedAt, CooldownUntil time.Time
	CredVersion                           int64
	LastError                             string
	DisabledNeedsLogin                    bool
}

type Snapshot struct {
	ID, Name, Identity, LastError         string
	State                                 State
	Inflight, Cap                         int
	AccessExp, CooldownUntil, RefreshedAt time.Time
	RecentTokens                          float64
	DisabledNeedsLogin                    bool
}

type account struct {
	AccountInit
	inflight int
	stale    bool
	fails429 int
	recent   float64
	usedAt   time.Time
}

func (a *account) usageAt(now time.Time) float64 {
	if a.recent == 0 || !now.After(a.usedAt) {
		return a.recent
	}
	return a.recent * math.Exp2(-now.Sub(a.usedAt).Hours())
}

func (a *account) snapshot(now time.Time) Snapshot {
	return Snapshot{
		ID: a.ID, Name: a.Name, Identity: a.Identity, LastError: a.LastError,
		State: a.State, Inflight: a.inflight, Cap: a.Cap, AccessExp: a.AccessExp,
		CooldownUntil: a.CooldownUntil, RefreshedAt: a.RefreshedAt, RecentTokens: a.usageAt(now),
		DisabledNeedsLogin: a.DisabledNeedsLogin || a.AccessToken == "",
	}
}

func (p *Pool) effectiveCap(capacity int) int {
	if capacity <= 0 {
		return p.opts.DefaultCap
	}
	return capacity
}

func (p *Pool) Upsert(init AccountInit) {
	now := p.opts.Now()
	init.Cap = p.effectiveCap(init.Cap)
	if init.State > Disabled {
		init.State = Disabled
	}
	if init.State != Cooling {
		init.CooldownUntil = time.Time{}
	}
	var refreshes []string
	p.mu.Lock()
	a := p.accounts[init.ID]
	var changed, stale bool
	if a == nil {
		// Pay for free-slice growth at admission. Release must never copy
		// thousands of pointers to make room for a returning account.
		p.free = slices.Grow(p.free, len(p.accounts)+1-len(p.free))
		a = &account{}
		p.accounts[init.ID] = a
	} else {
		// Metadata updates can race with credential rotation. Retain the
		// current generation unless the incoming version strictly advances it.
		if init.CredVersion <= a.CredVersion {
			init.AccessToken, init.RefreshToken = a.AccessToken, a.RefreshToken
			init.AccessExp, init.RefreshedAt = a.AccessExp, a.RefreshedAt
			init.CredVersion, stale = a.CredVersion, a.stale
		}
		changed = a.State != init.State || !a.CooldownUntil.Equal(init.CooldownUntil) || a.LastError != init.LastError
		p.counts[a.State]--
		p.forgetIdentity(a)
	}
	a.AccountInit, a.stale, a.fails429 = init, stale, 0
	p.counts[a.State]++
	if a.Identity != "" {
		p.byIdentity[a.Identity] = a.ID
	}
	if a.State == Cooling {
		p.scheduleCooldown(a)
	}
	p.offer(a, now, &refreshes)
	if changed {
		p.stateChanged(a, now)
	}
	p.mu.Unlock()
	p.notifyRefresh(refreshes)
}

func (p *Pool) forgetIdentity(a *account) {
	if a.Identity != "" && p.byIdentity[a.Identity] == a.ID {
		delete(p.byIdentity, a.Identity)
	}
}

func (p *Pool) Remove(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if a := p.accounts[id]; a != nil {
		delete(p.accounts, id)
		p.forgetIdentity(a)
		p.counts[a.State]--
		p.inflight -= a.inflight
		if i, ok := p.pos[id]; ok {
			p.removeFree(id, i)
		}
	}
}

func (p *Pool) SetDisabled(id string, b bool) {
	now := p.opts.Now()
	var refreshes []string
	p.mu.Lock()
	if a := p.accounts[id]; a != nil {
		if b && a.State != Disabled {
			a.DisabledNeedsLogin = a.State == NeedsLogin || a.AccessToken == ""
			p.setState(a, Disabled, time.Time{}, a.LastError, now)
		} else if !b && a.State == Disabled {
			if a.DisabledNeedsLogin || a.AccessToken == "" {
				reason := a.LastError
				if reason == "" {
					reason = "凭据不可用"
				}
				a.DisabledNeedsLogin = false
				p.setState(a, NeedsLogin, time.Time{}, reason, now)
				p.mu.Unlock()
				return
			}
			p.setState(a, Active, time.Time{}, "", now)
			if a.stale {
				refreshes = append(refreshes, a.ID)
			}
			p.offer(a, now, &refreshes)
		}
	}
	p.mu.Unlock()
	p.notifyRefresh(refreshes)
}

func (p *Pool) SetCap(id string, cap int) {
	now := p.opts.Now()
	var refreshes []string
	p.mu.Lock()
	if a := p.accounts[id]; a != nil {
		a.Cap = p.effectiveCap(cap)
		p.offer(a, now, &refreshes)
	}
	p.mu.Unlock()
	p.notifyRefresh(refreshes)
}

func (p *Pool) UpdateToken(id, access, refresh string, exp time.Time, version int64) bool {
	now := p.opts.Now()
	var refreshes []string
	p.mu.Lock()
	a := p.accounts[id]
	if a == nil {
		p.mu.Unlock()
		return false
	}
	// A delayed refresh may finish after a re-import. Like persistent
	// credential writes, an already superseded version is a successful no-op.
	if version <= a.CredVersion {
		p.mu.Unlock()
		return true
	}
	a.AccessToken, a.RefreshToken, a.AccessExp = access, refresh, exp
	a.CredVersion, a.RefreshedAt, a.stale = version, now, false
	p.offer(a, now, &refreshes)
	p.mu.Unlock()
	p.notifyRefresh(refreshes)
	return true
}

func (p *Pool) Credentials(id string) (refresh string, version int64, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if a := p.accounts[id]; a != nil {
		return a.RefreshToken, a.CredVersion, true
	}
	return "", 0, false
}

func (p *Pool) MarkNeedsLogin(id, reason string) {
	now := p.opts.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	if a := p.accounts[id]; a != nil && a.State != Disabled {
		p.setState(a, NeedsLogin, time.Time{}, reason, now)
	}
}

func (p *Pool) FindByIdentity(identity string) (id string, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	id, ok = p.byIdentity[identity]
	return
}

func (p *Pool) Get(id string) (Snapshot, bool) {
	now := p.opts.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	if a := p.accounts[id]; a != nil {
		return a.snapshot(now), true
	}
	return Snapshot{}, false
}

type ListFilter struct {
	State, Query  string
	Offset, Limit int
}

func (p *Pool) List(f ListFilter) ([]Snapshot, int) {
	now := p.opts.Now()
	query := strings.ToLower(f.Query)
	var rows []Snapshot

	// Lock both map iteration and the copy of each account. Release between
	// rows so an administrative listing cannot delay leases for a full scan.
	p.mu.Lock()
	for _, a := range p.accounts {
		s := a.snapshot(now)
		p.mu.Unlock()
		if (f.State == "" || s.State.String() == f.State) && (query == "" ||
			strings.Contains(strings.ToLower(s.Name), query) ||
			strings.Contains(strings.ToLower(s.Identity), query) ||
			strings.Contains(strings.ToLower(s.ID), query)) {
			rows = append(rows, s)
		}
		p.mu.Lock()
	}
	p.mu.Unlock()
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Name == rows[j].Name {
			return rows[i].ID < rows[j].ID
		}
		return rows[i].Name < rows[j].Name
	})
	total := len(rows)
	start := min(max(0, f.Offset), total)
	end := total
	if f.Limit > 0 {
		end = start + min(f.Limit, total-start)
	}
	return rows[start:end], total
}

type Stats struct{ Active, Cooling, NeedsLogin, Disabled, Inflight, Waiting int }

func (p *Pool) Stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return Stats{
		Active: p.counts[Active], Cooling: p.counts[Cooling], NeedsLogin: p.counts[NeedsLogin],
		Disabled: p.counts[Disabled], Inflight: p.inflight, Waiting: p.waiters.Len(),
	}
}

func (p *Pool) setState(a *account, state State, until time.Time, reason string, now time.Time) {
	if a.State == state && a.CooldownUntil.Equal(until) && a.LastError == reason {
		return
	}
	p.counts[a.State]--
	a.State, a.CooldownUntil, a.LastError = state, until, reason
	p.counts[a.State]++
	p.syncFree(a)
	if state == Cooling {
		p.scheduleCooldown(a)
	}
	p.stateChanged(a, now)
}

// Queue a credential-free copy in transition order. A single drain runs
// only while notifications are pending and never waits for persistence.
func (p *Pool) stateChanged(a *account, now time.Time) {
	if p.opts.OnStateChange == nil {
		return
	}
	p.changes.PushBack(a.snapshot(now))
	if p.changes.Len() == 1 {
		go p.publishChanges()
	}
}

func (p *Pool) publishChanges() {
	p.mu.Lock()
	for e := p.changes.Front(); e != nil; e = p.changes.Front() {
		value := e.Value
		p.mu.Unlock()
		switch item := value.(type) {
		case Snapshot:
			p.opts.OnStateChange(item)
		case chan struct{}:
			close(item)
		}
		p.mu.Lock()
		p.changes.Remove(e)
	}
	p.mu.Unlock()
}

// RestoreRefreshLogin clears a refresh-origin login requirement only for the
// credential generation that was successfully persisted.
func (p *Pool) RestoreRefreshLogin(id string, version int64) bool {
	now := p.opts.Now()
	var refreshes []string
	p.mu.Lock()
	a := p.accounts[id]
	if a == nil || a.CredVersion != version || !a.snapshot(now).RefreshLoginRequired() {
		p.mu.Unlock()
		return false
	}
	state := Active
	if a.State == Disabled {
		state = Disabled
		a.DisabledNeedsLogin = false
	}
	p.setState(a, state, time.Time{}, "", now)
	p.offer(a, now, &refreshes)
	p.mu.Unlock()
	p.notifyRefresh(refreshes)
	return true
}

// RefreshLoginRequired identifies only the refresher's persisted login reasons.
func (s Snapshot) RefreshLoginRequired() bool {
	return (s.State == NeedsLogin || (s.State == Disabled && s.DisabledNeedsLogin)) &&
		(s.LastError == "刷新令牌已失效" || s.LastError == "续期结果不确定，令牌已失效，请重新登录")
}

// StoredState retains a disabled account's prior login requirement.
func (s Snapshot) StoredState() string {
	if s.State == Disabled && s.DisabledNeedsLogin {
		return "disabled_needs_login"
	}
	return s.State.String()
}

// WaitStateChanges waits until previously queued state notifications have been delivered.
func (p *Pool) WaitStateChanges(ctx context.Context) error {
	p.mu.Lock()
	if p.changes.Len() == 0 {
		p.mu.Unlock()
		return nil
	}
	done := make(chan struct{})
	p.changes.PushBack(done)
	p.mu.Unlock()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
