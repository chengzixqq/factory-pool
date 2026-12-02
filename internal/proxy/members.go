package proxy

import (
	"net/http"
	"strings"
	"sync"
	"time"

	"factorypool/internal/store"
	"factorypool/internal/vault"
)

type Member struct {
	ID, Name         string
	RPM, Concurrency int
}

type memberEntry struct {
	member             *Member
	digest             string
	enabled            bool
	inflight, requests int
	window             time.Time
}

type Members struct {
	mu       sync.Mutex
	byDigest map[string]*memberEntry
	byID     map[string]*memberEntry
}

func NewMembers(rows []store.MemberRow) *Members {
	m := &Members{byDigest: make(map[string]*memberEntry), byID: make(map[string]*memberEntry)}
	for _, row := range rows {
		m.Upsert(row)
	}
	return m
}

func (m *Members) Upsert(row store.MemberRow) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.byID[row.ID]
	if e == nil {
		e = &memberEntry{}
		m.byID[row.ID] = e
	} else {
		delete(m.byDigest, e.digest)
	}
	e.member = &Member{ID: row.ID, Name: row.Name, RPM: row.RPM, Concurrency: row.Concurrency}
	e.digest, e.enabled = row.Digest, row.Enabled
	if row.Enabled {
		m.byDigest[row.Digest] = e
	}
}

func (m *Members) Remove(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e := m.byID[id]; e != nil {
		delete(m.byDigest, e.digest)
		delete(m.byID, id)
	}
}

func (m *Members) Authenticate(r *http.Request) (*Member, bool) {
	key := r.Header.Get("x-api-key")
	fields := strings.Fields(r.Header.Get("Authorization"))
	if len(fields) > 0 && strings.EqualFold(fields[0], "Bearer") {
		if len(fields) != 2 {
			return nil, false
		}
		key = fields[1]
	}
	if key == "" {
		return nil, false
	}
	digest := vault.Digest(key)
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.byDigest[digest]
	if e == nil || !e.enabled {
		return nil, false
	}
	return e.member, true
}

func (m *Members) Begin(mem *Member) (release func(), err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.byID[mem.ID]
	if e == nil || !e.enabled {
		return nil, &RequestError{Status: 401, Type: "authentication_error", Message: "invalid API key"}
	}
	now := time.Now()
	if e.window.IsZero() || now.Sub(e.window) >= time.Minute {
		e.window, e.requests = now, 0
	}
	if (e.member.Concurrency > 0 && e.inflight >= e.member.Concurrency) || (e.member.RPM > 0 && e.requests >= e.member.RPM) {
		return nil, &RequestError{Status: 429, Type: "rate_limit_error", Message: "member rate limit exceeded"}
	}
	e.inflight++
	e.requests++
	var once sync.Once
	return func() {
		once.Do(func() {
			m.mu.Lock()
			e.inflight--
			m.mu.Unlock()
		})
	}, nil
}
