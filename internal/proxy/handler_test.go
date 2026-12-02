package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"factorypool/internal/config"
	"factorypool/internal/metrics"
	"factorypool/internal/mockupstream"
	"factorypool/internal/pool"
	"factorypool/internal/refresh"
	"factorypool/internal/store"
	"factorypool/internal/vault"
)

const streamRequest = `{"model":"alias","stream":true,"messages":[{"role":"user","content":"hello"}],"metadata":{"user_id":"fpk_test_member_secret_session_chat"}}`
const jsonRequest = `{"model":"alias","messages":[{"role":"user","content":"hello"}]}`

type usageCollector struct {
	mu   sync.Mutex
	rows []store.UsageRecord
	drop bool
}

func (s *usageCollector) RecordUsage(row store.UsageRecord) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.drop {
		return false
	}
	s.rows = append(s.rows, row)
	return true
}
func (s *usageCollector) records() []store.UsageRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]store.UsageRecord(nil), s.rows...)
}

type credentialMemory struct {
	mu   sync.Mutex
	rows map[string]store.AccountRow
}

func (s *credentialMemory) SaveCred(ctx context.Context, id string, blob []byte, version, exp, at int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	row, ok := s.rows[id]
	if !ok {
		return store.ErrNotFound
	}
	if version > row.CredVersion {
		row.Cred, row.CredVersion, row.AccessExp, row.RefreshedAt = blob, version, exp, at
		s.rows[id] = row
	}
	return ctx.Err()
}
func (s *credentialMemory) LoadAccount(ctx context.Context, id string) (store.AccountRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row, ok := s.rows[id]
	if !ok {
		return row, store.ErrNotFound
	}
	return row, ctx.Err()
}

type proxyFixture struct {
	m      *mockupstream.Server
	p      *pool.Pool
	r      *refresh.Refresher
	v      *vault.Vault
	creds  *credentialMemory
	oauth  *refresh.OAuth
	usage  *usageCollector
	d      Deps
	access map[string]string
}

func withProxy(t *testing.T, ids []string, test func(*testing.T, *proxyFixture)) {
	t.Helper()
	mock := mockupstream.New()
	defer mock.Close()
	synctest.Test(t, func(t *testing.T) {
		f := &proxyFixture{m: mock, creds: &credentialMemory{rows: map[string]store.AccountRow{}}, usage: &usageCollector{}, access: map[string]string{}}
		var err error
		f.v, err = vault.New(make([]byte, 32))
		if err != nil {
			t.Fatal(err)
		}
		up := config.DefaultUpstream()
		up.MessagesURL, up.TokenURL = mock.URL+"/v1/messages", mock.URL+"/token"
		cfg := config.Config{BodyLimit: 1 << 20, FirstByteTimeout: time.Second, StreamIdleTimeout: time.Second, MaxFailover: 1}
		models := NewModelMap([]store.ModelRow{{Alias: "alias", Upstream: "mock-model", Listed: true}, {Alias: "hidden", Upstream: "private-model"}})
		f.p = pool.New(pool.Options{DefaultCap: 1, QueueWait: 100 * time.Millisecond, QueueMax: 10, StickyTTL: time.Hour, StickyMax: 100, Seed: 42, OnNeedsRefresh: func(id string) { f.r.Urgent(id) }})
		client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
		f.d = Deps{Pool: f.p, Members: NewMembers([]store.MemberRow{memberRow()}), Models: func() *ModelMap { return models }, Upstream: func() config.Upstream { return up }, Usage: f.usage, HTTP: client, Cfg: cfg, Metrics: metrics.NewRegistry(), Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
		f.oauth = &refresh.OAuth{HTTP: client, Upstream: f.d.Upstream, Now: time.Now}
		f.r = refresh.New(f.oauth, f.p, f.creds, f.v, refresh.Options{DataDir: t.TempDir(), Now: time.Now, Seed: 42, Log: f.d.Log})
		for _, id := range ids {
			f.add(t, id, true)
		}
		ctx, cancel := context.WithCancel(context.Background())
		stopped := make(chan struct{})
		go func() { defer close(stopped); f.r.Run(ctx) }()
		defer func() { cancel(); <-stopped; client.CloseIdleConnections() }()
		test(t, f)
	})
}
func (f *proxyFixture) add(t *testing.T, id string, issue bool) {
	t.Helper()
	rt, access, exp := f.m.Issue(id), "old-access", time.Now().Add(8*time.Hour)
	if issue {
		tokens, err := f.oauth.Refresh(t.Context(), rt)
		if err != nil {
			t.Fatal(err)
		}
		rt, access, exp = tokens.Refresh, tokens.Access, tokens.Expires
	}
	f.access[id] = access
	f.p.Upsert(pool.AccountInit{ID: id, Identity: id, AccessToken: access, RefreshToken: rt, AccessExp: exp, CredVersion: 1})
	f.creds.mu.Lock()
	f.creds.rows[id] = store.AccountRow{ID: id, State: "active", CredVersion: 1, Cred: refresh.SealCred(f.v, id, access, rt), AccessExp: exp.Unix()}
	f.creds.mu.Unlock()
}
func (f *proxyFixture) pin(t *testing.T, id string) {
	t.Helper()
	var exclude []string
	for other := range f.access {
		if other != id {
			exclude = append(exclude, other)
		}
	}
	lease, err := f.p.Acquire(t.Context(), "member-1:chat", exclude)
	if err != nil || lease.AccountID != id {
		t.Fatal("could not establish account affinity")
	}
	lease.Release(0)
}
func (f *proxyFixture) request(method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+memberKey)
	req.Header.Set("X-Claude-Code-Session-Id", "chat")
	w := httptest.NewRecorder()
	NewHandler(f.d).ServeHTTP(w, req)
	return w
}
func messageRequests(f *proxyFixture) []mockupstream.Recorded {
	var out []mockupstream.Recorded
	for _, r := range f.m.Requests() {
		if r.Path == "/v1/messages" {
			out = append(out, r)
		}
	}
	return out
}
func requireErrorType(t *testing.T, w *httptest.ResponseRecorder, status int, typ string) {
	t.Helper()
	var body struct {
		Type  string
		Error struct{ Type, Message string }
	}
	if w.Code != status || json.Unmarshal(w.Body.Bytes(), &body) != nil || body.Type != "error" || body.Error.Type != typ {
		t.Fatalf("response = %d %q, want %d %s", w.Code, w.Body.String(), status, typ)
	}
}
func requireUsage(t *testing.T, f *proxyFixture, status string, input, output int64) store.UsageRecord {
	t.Helper()
	rows := f.usage.records()
	if len(rows) == 0 {
		t.Fatal("no usage recorded")
	}
	row := rows[len(rows)-1]
	if row.Status != status || row.Input != input || row.Output != output {
		t.Fatalf("usage = %+v, want %s %d/%d", row, status, input, output)
	}
	if f.p.Stats().Inflight != 0 {
		t.Fatal("lease was not released")
	}
	return row
}

func TestMessagesStreamHappyPath(t *testing.T) {
	withProxy(t, []string{"A"}, func(t *testing.T, f *proxyFixture) {
		w := f.request("POST", "/v1/messages", streamRequest)
		expected := strings.Join(mockupstream.DefaultStreamEvents("mock-model"), "")
		if w.Code != 200 || w.Body.String() != expected {
			t.Fatalf("stream = %d %q, want complete upstream stream", w.Code, w.Body.String())
		}
		requests := messageRequests(f)
		if len(requests) != 1 {
			t.Fatalf("upstream requests = %d", len(requests))
		}
		r := requests[0]
		var body map[string]json.RawMessage
		if json.Unmarshal(r.Body, &body) != nil || string(body["model"]) != `"mock-model"` {
			t.Fatal("model was not mapped")
		}
		if bytes.Contains(r.Body, []byte("user_id")) || bytes.Contains(r.Body, []byte("fpk_")) || strings.Contains(r.Header.Get("Authorization"), "fpk_") || r.Header.Get("X-Api-Key") != "" {
			t.Fatal("member credentials leaked upstream")
		}
		if r.Header.Get("Authorization") != "Bearer "+f.access["A"] {
			t.Fatal("upstream did not receive account access token")
		}
		row := requireUsage(t, f, "ok", 42, 5)
		if row.MemberID != "member-1" || row.AccountID != "A" || row.Model != "alias" || row.HTTPStatus != 200 {
			t.Fatalf("wrong usage identity %+v", row)
		}
		snap, _ := f.p.Get("A")
		if snap.RecentTokens != 47 {
			t.Fatalf("released tokens = %v, want 47", snap.RecentTokens)
		}
	})
}
func TestMessagesNonStream(t *testing.T) {
	withProxy(t, []string{"A"}, func(t *testing.T, f *proxyFixture) {
		const body = " {\"id\":\"msg_a\",\"usage\":{\"input_tokens\":7,\"output_tokens\":3,\"cache_read_input_tokens\":4,\"cache_creation_input_tokens\":2}}\n"
		f.m.Script("A", mockupstream.Behavior{Body: body})
		w := f.request("POST", "/v1/messages", jsonRequest)
		if w.Code != 200 || w.Body.String() != body {
			t.Fatalf("response = %d %q", w.Code, w.Body.String())
		}
		row := requireUsage(t, f, "ok", 7, 3)
		if row.CacheRead != 4 || row.CacheWrite != 2 {
			t.Fatalf("cache usage lost %+v", row)
		}
	})
}
func TestAuthBearerAndXAPIKey(t *testing.T) {
	withProxy(t, nil, func(t *testing.T, f *proxyFixture) {
		for _, h := range []string{"Authorization", "x-api-key"} {
			req := httptest.NewRequest("GET", "/v1/models", nil)
			value := memberKey
			if h == "Authorization" {
				value = "Bearer " + memberKey
			}
			req.Header.Set(h, value)
			w := httptest.NewRecorder()
			NewHandler(f.d).ServeHTTP(w, req)
			if w.Code != 200 {
				t.Fatalf("%s returned %d", h, w.Code)
			}
		}
		for _, path := range []string{"/v1/models", "/v1/messages", "/v1/messages/count_tokens"} {
			method := "POST"
			if path == "/v1/models" {
				method = "GET"
			}
			req := httptest.NewRequest(method, path, strings.NewReader(jsonRequest))
			req.Header.Set("Authorization", "Bearer unknown")
			w := httptest.NewRecorder()
			NewHandler(f.d).ServeHTTP(w, req)
			requireErrorType(t, w, 401, "authentication_error")
		}
		if len(f.m.Requests()) != 0 {
			t.Fatal("authentication failure reached upstream")
		}
	})
}
func TestUnauthenticatedRequestsSkipUsage(t *testing.T) {
	withProxy(t, nil, func(t *testing.T, f *proxyFixture) {
		for _, path := range []string{"/v1/messages", "/v1/messages/count_tokens"} {
			for _, authorization := range []string{"", "Bearer unknown"} {
				req := httptest.NewRequest("POST", path, strings.NewReader(jsonRequest))
				req.Header.Set("Authorization", authorization)
				w := httptest.NewRecorder()
				NewHandler(f.d).ServeHTTP(w, req)
				requireErrorType(t, w, 401, "authentication_error")
			}
		}
		if rows := f.usage.records(); len(rows) != 0 {
			t.Errorf("unauthenticated requests recorded %d usage rows, want 0", len(rows))
		}
		var out bytes.Buffer
		f.d.Metrics.WriteText(&out)
		if !strings.Contains(out.String(), "fp_requests_total{status=\"client_error\"} 4\n") {
			t.Errorf("unauthenticated requests missing from metrics: %q", out.String())
		}
	})
}
func TestFailoverOn429BeforeOutput(t *testing.T) {
	withProxy(t, []string{"A", "B"}, func(t *testing.T, f *proxyFixture) {
		f.pin(t, "A")
		f.m.Script("A", mockupstream.Behavior{Status: 429, Body: `{"error":{"message":"slow down"}}`, RetryAfter: "30"})
		w := f.request("POST", "/v1/messages", streamRequest)
		requests := messageRequests(f)
		snap, _ := f.p.Get("A")
		if w.Code != 200 || len(requests) != 2 || requests[0].Identity != "A" || requests[1].Identity != "B" || snap.State != pool.Cooling {
			t.Fatalf("failover response=%d requests=%d state=%s", w.Code, len(requests), snap.State)
		}
		requireUsage(t, f, "ok", 42, 5)
	})
}
func TestFailoverOn401TriggersRefresh(t *testing.T) {
	withProxy(t, []string{"B"}, func(t *testing.T, f *proxyFixture) {
		f.add(t, "A", false)
		f.pin(t, "A")
		start := time.Now()
		w := f.request("POST", "/v1/messages", streamRequest)
		synctest.Wait()
		snap, _ := f.p.Get("A")
		if w.Code != 200 || len(messageRequests(f)) != 2 || f.m.RefreshCount("A") != 1 || snap.State != pool.Active || time.Since(start) > 2*time.Second {
			t.Fatalf("401 recovery response=%d refreshes=%d state=%s", w.Code, f.m.RefreshCount("A"), snap.State)
		}
		lease, err := f.p.Acquire(t.Context(), "", []string{"B"})
		if err != nil {
			t.Fatal("refreshed account unavailable")
		}
		defer lease.Release(0)
		if lease.AccessToken == "old-access" {
			t.Fatal("refreshed token was not published")
		}
	})
}
func TestErrorFirstEventFailsOver(t *testing.T) {
	withProxy(t, []string{"A", "B"}, func(t *testing.T, f *proxyFixture) {
		f.pin(t, "A")
		f.m.Script("A", mockupstream.Behavior{Events: []string{"event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"A overloaded\"}}\n\n"}})
		w := f.request("POST", "/v1/messages", streamRequest)
		if w.Code != 200 || w.Body.String() != strings.Join(mockupstream.DefaultStreamEvents("mock-model"), "") || len(messageRequests(f)) != 2 {
			t.Fatalf("first-error failover = %d %q", w.Code, w.Body.String())
		}
		snap, _ := f.p.Get("A")
		if snap.LastError != "upstream SSE error" {
			t.Errorf("first-event error reason = %q", snap.LastError)
		}
		requireUsage(t, f, "ok", 42, 5)
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

type observedBody struct {
	io.ReadCloser
	closed atomic.Bool
}

func (b *observedBody) Close() error { b.closed.Store(true); return b.ReadCloser.Close() }

// A pipe keeps time-based handler tests fully inside the synctest bubble.
// Real loopback socket reads would prevent the virtual clock from advancing.
func hangingTransport(events []string, calls *atomic.Int64, canceled chan struct{}, body **observedBody) *http.Client {
	return &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		reader, writer := io.Pipe()
		wrapped := &observedBody{ReadCloser: reader}
		*body = wrapped
		go func() {
			defer writer.Close()
			for _, event := range events {
				if _, err := io.WriteString(writer, event); err != nil {
					return
				}
			}
			<-r.Context().Done()
			close(canceled)
		}()
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: wrapped}, nil
	})}
}

type streamBridge struct {
	io.Reader
	original io.ReadCloser
	stalled  *io.PipeReader
}

func (b *streamBridge) Close() error {
	_ = b.stalled.Close()
	return b.original.Close()
}

func TestNoFailoverAfterOutput(t *testing.T) {
	withProxy(t, []string{"A", "B"}, func(t *testing.T, f *proxyFixture) {
		f.pin(t, "A")
		f.m.Script("A", mockupstream.Behavior{HangAfterEvents: 2})
		f.d.Cfg.StreamIdleTimeout = 200 * time.Millisecond
		events := mockupstream.DefaultStreamEvents("mock-model")[:2]
		original := f.d.HTTP.Transport
		var body *observedBody
		f.d.HTTP = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			resp, err := original.RoundTrip(req)
			if err != nil {
				return nil, err
			}
			source := bufio.NewReader(resp.Body)
			var prefix []byte
			for range 2 {
				event, err := PeekFirstEvent(source, 1<<20)
				if err != nil {
					resp.Body.Close()
					return nil, err
				}
				prefix = append(prefix, event.Raw...)
			}
			// The mock really hangs here. Represent only this stalled read with a
			// pipe so synctest can advance while preserving the live HTTP request.
			stalled, writer := io.Pipe()
			go func() { <-req.Context().Done(); writer.CloseWithError(req.Context().Err()) }()
			body = &observedBody{ReadCloser: &streamBridge{Reader: io.MultiReader(bytes.NewReader(prefix), stalled), original: resp.Body, stalled: stalled}}
			resp.Body = body
			return resp, nil
		})}
		start := time.Now()
		w := f.request("POST", "/v1/messages", streamRequest)
		if w.Code != 200 || !strings.HasPrefix(w.Body.String(), strings.Join(events, "")) || !strings.Contains(w.Body.String(), "event: error\n") || !strings.Contains(w.Body.String(), "upstream idle timeout") || len(messageRequests(f)) != 1 || time.Since(start) != 200*time.Millisecond {
			t.Fatalf("post-output timeout = %d %q, requests=%d elapsed=%v", w.Code, w.Body.String(), len(messageRequests(f)), time.Since(start))
		}
		if body == nil || !body.closed.Load() {
			t.Fatal("idle timeout left upstream body open")
		}
		requireUsage(t, f, "timeout", 42, 0)
		snap, _ := f.p.Get("A")
		if snap.State != pool.Cooling {
			t.Fatal("idle timeout did not report server error")
		}
		if snap.LastError != "idle timeout" {
			t.Errorf("idle timeout reason = %q", snap.LastError)
		}
	})
}

type notifyingWriter struct {
	*httptest.ResponseRecorder
	once    sync.Once
	flushed chan struct{}
}

func (w *notifyingWriter) Flush() { w.ResponseRecorder.Flush(); w.once.Do(func() { close(w.flushed) }) }
func TestClientCancelReleasesLeaseNoPenalty(t *testing.T) {
	withProxy(t, []string{"A"}, func(t *testing.T, f *proxyFixture) {
		f.m.Script("A", mockupstream.Behavior{HangAfterEvents: 2})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		req := httptest.NewRequest("POST", "/v1/messages", strings.NewReader(streamRequest)).WithContext(ctx)
		req.Header.Set("Authorization", "Bearer "+memberKey)
		w := &notifyingWriter{ResponseRecorder: httptest.NewRecorder(), flushed: make(chan struct{})}
		done := make(chan struct{})
		go func() { defer close(done); NewHandler(f.d).ServeHTTP(w, req) }()
		select {
		case <-w.flushed:
		case <-done:
			t.Fatalf("stream never started: status %d", w.Code)
		}
		start := time.Now()
		cancel()
		<-done
		synctest.Wait()
		snap, _ := f.p.Get("A")
		if f.p.Stats().Inflight != 0 || snap.State != pool.Active || time.Since(start) > 200*time.Millisecond {
			t.Fatal("cancel leaked lease or penalized account")
		}
		requireUsage(t, f, "canceled", 42, 0)
		var canceled bool
		for range 100000 {
			requests := messageRequests(f)
			if len(requests) == 1 && requests[0].Canceled {
				canceled = true
				break
			}
			runtime.Gosched()
		}
		if !canceled {
			t.Fatal("mock did not observe upstream cancellation before Close")
		}
	})
}
func TestAllBusyReturns529(t *testing.T) {
	withProxy(t, []string{"A"}, func(t *testing.T, f *proxyFixture) {
		var calls atomic.Int64
		canceled := make(chan struct{})
		var body *observedBody
		f.d.HTTP = hangingTransport(mockupstream.DefaultStreamEvents("mock-model")[:1], &calls, canceled, &body)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		req := httptest.NewRequest("POST", "/v1/messages", strings.NewReader(streamRequest)).WithContext(ctx)
		req.Header.Set("Authorization", "Bearer "+memberKey)
		w := &notifyingWriter{ResponseRecorder: httptest.NewRecorder(), flushed: make(chan struct{})}
		done := make(chan struct{})
		go func() { defer close(done); NewHandler(f.d).ServeHTTP(w, req) }()
		select {
		case <-w.flushed:
		case <-done:
			t.Fatalf("first request failed to hold lease: %d", w.Code)
		}
		start := time.Now()
		second := f.request("POST", "/v1/messages", jsonRequest)
		requireErrorType(t, second, 529, "overloaded_error")
		if time.Since(start) != 100*time.Millisecond || calls.Load() != 1 {
			t.Fatal("queue wait or account cap not enforced")
		}
		cancel()
		<-done
		<-canceled
		if f.p.Stats().Inflight != 0 {
			t.Fatal("busy request leaked lease")
		}
		rows := f.usage.records()
		if len(rows) != 2 || rows[0].Status != "overloaded" {
			t.Fatalf("overload usage not recorded %+v", rows)
		}
	})
}
func TestBodyLimit413(t *testing.T) {
	withProxy(t, nil, func(t *testing.T, f *proxyFixture) {
		f.d.Cfg.BodyLimit = 8
		requireErrorType(t, f.request("POST", "/v1/messages", jsonRequest), 413, "request_too_large")
		if len(f.m.Requests()) != 0 {
			t.Fatal("oversized request reached upstream")
		}
	})
}
func TestMemberConcurrencyLimit(t *testing.T) {
	withProxy(t, []string{"A"}, func(t *testing.T, f *proxyFixture) {
		row := memberRow()
		row.Concurrency = 1
		f.d.Members.Upsert(row)
		var calls atomic.Int64
		canceled := make(chan struct{})
		var body *observedBody
		f.d.HTTP = hangingTransport(mockupstream.DefaultStreamEvents("mock-model")[:1], &calls, canceled, &body)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		req := httptest.NewRequest("POST", "/v1/messages", strings.NewReader(streamRequest)).WithContext(ctx)
		req.Header.Set("Authorization", "Bearer "+memberKey)
		w := &notifyingWriter{ResponseRecorder: httptest.NewRecorder(), flushed: make(chan struct{})}
		done := make(chan struct{})
		go func() { defer close(done); NewHandler(f.d).ServeHTTP(w, req) }()
		select {
		case <-w.flushed:
		case <-done:
			t.Fatalf("first request did not start: %d", w.Code)
		}
		requireErrorType(t, f.request("POST", "/v1/messages", jsonRequest), 429, "rate_limit_error")
		cancel()
		<-done
		<-canceled
		// A completed HTTP request must release the member admission as well.
		f.d.HTTP = &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
		defer f.d.HTTP.CloseIdleConnections()
		if next := f.request("POST", "/v1/messages", jsonRequest); next.Code != 200 {
			t.Fatalf("member slot leaked: status %d", next.Code)
		}
	})
}

func TestQuotaErrorCoolsAccount(t *testing.T) {
	withProxy(t, []string{"A"}, func(t *testing.T, f *proxyFixture) {
		f.d.Cfg.MaxFailover = 0
		f.m.Script("A", mockupstream.Behavior{Status: 429, Body: `{"error":{"message":"usage limit reached"}}`})
		start := time.Now()
		w := f.request("POST", "/v1/messages", jsonRequest)
		snap, _ := f.p.Get("A")
		if w.Code != 429 || snap.State != pool.Cooling || snap.CooldownUntil.Sub(start) != time.Hour {
			t.Fatalf("quota = status %d state %s cooldown %v", w.Code, snap.State, snap.CooldownUntil.Sub(start))
		}
		requireUsage(t, f, "upstream_error", 0, 0)
	})
}
func TestOther4xxPassThroughNoPenalty(t *testing.T) {
	withProxy(t, []string{"A", "B"}, func(t *testing.T, f *proxyFixture) {
		f.pin(t, "A")
		const body = " {\"type\":\"error\", \"error\":{\"type\":\"invalid_request_error\"}}\n"
		f.m.Script("A", mockupstream.Behavior{Status: 400, Body: body})
		w := f.request("POST", "/v1/messages", jsonRequest)
		snap, _ := f.p.Get("A")
		if w.Code != 400 || w.Body.String() != body || snap.State != pool.Active || len(messageRequests(f)) != 1 {
			t.Fatalf("4xx pass-through = %d %q state %s", w.Code, w.Body.String(), snap.State)
		}
		requireUsage(t, f, "client_error", 0, 0)
	})
}
func TestCountTokensLocalAndPassthrough(t *testing.T) {
	withProxy(t, []string{"A"}, func(t *testing.T, f *proxyFixture) {
		const body = `{"model":"alias","system":"abc","messages":[1, 2],"tools":[]}`
		w := f.request("POST", "/v1/messages/count_tokens", body)
		var result struct {
			Input int `json:"input_tokens"`
		}
		// Raw byte lengths are 5 + 6 + 2 = 13, rounded up after division by 4.
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil || result.Input != 4 {
			t.Fatalf("local count = %d %q", w.Code, w.Body.String())
		}
		if len(f.m.Requests()) != 1 {
			t.Fatal("local count acquired or called upstream")
		}
		up := f.d.Upstream()
		up.CountTokensURL = f.m.URL + "/v1/messages/count_tokens"
		f.d.Upstream = func() config.Upstream { return up }
		w = f.request("POST", "/v1/messages/count_tokens", body)
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil || result.Input != 42 {
			t.Fatalf("proxied count = %d %q", w.Code, w.Body.String())
		}
		requests := f.m.Requests()
		last := requests[len(requests)-1]
		if last.Path != "/v1/messages/count_tokens" || last.Header.Get("Authorization") != "Bearer "+f.access["A"] || !bytes.Contains(last.Body, []byte(`"model":"mock-model"`)) {
			t.Fatal("count_tokens did not use account credentials and model mapping")
		}
		if f.p.Stats().Inflight != 0 {
			t.Fatal("count_tokens leaked lease")
		}
	})
}
func TestModelsList(t *testing.T) {
	withProxy(t, nil, func(t *testing.T, f *proxyFixture) {
		w := f.request("GET", "/v1/models", "")
		var response struct {
			Data []struct {
				Type, ID    string
				DisplayName string `json:"display_name"`
				CreatedAt   string `json:"created_at"`
			}
			HasMore bool   `json:"has_more"`
			First   string `json:"first_id"`
			Last    string `json:"last_id"`
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &response) != nil || len(response.Data) != 1 {
			t.Fatalf("models = %d %q", w.Code, w.Body.String())
		}
		model := response.Data[0]
		if model.ID != "alias" || model.Type != "model" || model.DisplayName != "alias" || model.CreatedAt != "2025-01-01T00:00:00Z" || response.HasMore || response.First != "alias" || response.Last != "alias" {
			t.Fatalf("wrong model list %q", w.Body.String())
		}
	})
}

func TestUpstreamResponseClassification(t *testing.T) {
	for _, tc := range []struct {
		name        string
		code        int
		body, retry string
		state       pool.State
		delay       time.Duration
		message     string
	}{
		{"unauthorized", 401, `{"error":{"message":"expired"}}`, "", pool.NeedsLogin, 0, "upstream 401"},
		{"forbidden", 403, `{"error":{"message":"denied"}}`, "", pool.NeedsLogin, 0, "upstream 403"},
		{"forbidden quota", 403, `{"error":{"message":"USAGE LIMIT reached"}}`, "", pool.Cooling, time.Hour, "upstream 403"},
		{"payment required", 402, `{}`, "", pool.Cooling, time.Hour, "upstream 402"},
		{"rate seconds", 429, `{}`, "17", pool.Cooling, 17 * time.Second, "upstream 429"},
		{"rate http date", 429, `{}`, "Sat, 01 Jan 2000 00:00:23 GMT", pool.Cooling, 23 * time.Second, "upstream 429"},
		{"quota retry after", 429, `{"error":{"message":"quota"}}`, "19", pool.Cooling, 19 * time.Second, "upstream 429"},
		{"server error", 503, `{"error":{"message":"busy"}}`, "", pool.Cooling, 30 * time.Second, "upstream 503"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withProxy(t, []string{"A"}, func(t *testing.T, f *proxyFixture) {
				f.d.Cfg.MaxFailover = 0
				if tc.code == 401 {
					f.p.UpdateToken("A", f.access["A"], "", time.Now().Add(time.Hour), 2)
				}
				f.m.Script("A", mockupstream.Behavior{Status: tc.code, Body: tc.body, RetryAfter: tc.retry})
				start := time.Now()
				w := f.request("POST", "/v1/messages", jsonRequest)
				snap, _ := f.p.Get("A")
				if w.Code != tc.code || w.Body.String() != tc.body || snap.State != tc.state {
					t.Fatalf("classification response=%d body=%q state=%s", w.Code, w.Body.String(), snap.State)
				}
				if tc.delay > 0 && snap.CooldownUntil.Sub(start) != tc.delay {
					t.Fatalf("cooldown=%v, want %v", snap.CooldownUntil.Sub(start), tc.delay)
				}
				if snap.LastError != tc.message {
					t.Errorf("account error reason = %q, want %q", snap.LastError, tc.message)
				}
				requireUsage(t, f, "upstream_error", 0, 0)
			})
		})
	}
}
func TestFailoverExhaustionAndNetworkError(t *testing.T) {
	t.Run("last SSE error response", func(t *testing.T) {
		withProxy(t, []string{"A", "B"}, func(t *testing.T, f *proxyFixture) {
			f.pin(t, "A")
			f.m.Script("A", mockupstream.Behavior{Status: 503, Body: `{"error":"A"}`})
			events := []string{
				"event: error\ndata: {\"error\":{\"type\":\"overloaded_error\",\"message\":\"B overloaded\"}}\n\n",
				": final upstream detail\n\n",
			}
			f.m.Script("B", mockupstream.Behavior{Events: events})
			w := f.request("POST", "/v1/messages", streamRequest)
			if w.Code != 200 || w.Body.String() != strings.Join(events, "") || len(messageRequests(f)) != 2 {
				t.Fatalf("last SSE response = %d %q, want complete final upstream body", w.Code, w.Body.String())
			}
			requireUsage(t, f, "upstream_error", 0, 0)
		})
	})
	t.Run("last HTTP response", func(t *testing.T) {
		withProxy(t, []string{"A", "B"}, func(t *testing.T, f *proxyFixture) {
			f.pin(t, "A")
			f.m.Script("A", mockupstream.Behavior{Status: 500, Body: `{"error":"A"}`})
			f.m.Script("B", mockupstream.Behavior{Status: 503, Body: `{"error":"B"}`})
			w := f.request("POST", "/v1/messages", jsonRequest)
			if w.Code != 503 || w.Body.String() != `{"error":"B"}` || len(messageRequests(f)) != 2 {
				t.Fatalf("exhaustion = %d %q", w.Code, w.Body.String())
			}
			requireUsage(t, f, "upstream_error", 0, 0)
		})
	})
	t.Run("connection errors", func(t *testing.T) {
		withProxy(t, []string{"A", "B"}, func(t *testing.T, f *proxyFixture) {
			var calls int
			f.d.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) { calls++; return nil, errors.New("connection failed") })}
			w := f.request("POST", "/v1/messages", jsonRequest)
			requireErrorType(t, w, 502, "api_error")
			if calls != 2 {
				t.Fatalf("network attempts=%d, want 2", calls)
			}
			for _, id := range []string{"A", "B"} {
				snap, _ := f.p.Get(id)
				if snap.State != pool.Cooling || snap.CooldownUntil.Sub(time.Now()) != 10*time.Second {
					t.Fatal("network error did not cool account")
				}
				if snap.LastError != "network error" {
					t.Errorf("network error reason = %q", snap.LastError)
				}
			}
			requireUsage(t, f, "upstream_error", 0, 0)
		})
	})
}
func TestFirstEventTimeoutClosesUpstream(t *testing.T) {
	withProxy(t, []string{"A"}, func(t *testing.T, f *proxyFixture) {
		f.d.Cfg.MaxFailover, f.d.Cfg.FirstByteTimeout = 0, 150*time.Millisecond
		var calls atomic.Int64
		canceled := make(chan struct{})
		var body *observedBody
		f.d.HTTP = hangingTransport(nil, &calls, canceled, &body)
		start := time.Now()
		w := f.request("POST", "/v1/messages", streamRequest)
		requireErrorType(t, w, 502, "api_error")
		if time.Since(start) != 150*time.Millisecond || body == nil || !body.closed.Load() {
			t.Fatal("first event timeout did not bound read and close response body")
		}
		<-canceled
		requireUsage(t, f, "timeout", 0, 0)
		snap, _ := f.p.Get("A")
		if snap.LastError != "upstream stream read error" {
			t.Errorf("first-event timeout reason = %q", snap.LastError)
		}
	})
}
func TestResponseBodyTimeoutAfterHeaders(t *testing.T) {
	for _, tc := range []struct {
		name, request string
		code          int
	}{
		{"non-stream success", jsonRequest, 200},
		{"rate limit error", streamRequest, 429},
		{"server error", streamRequest, 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withProxy(t, []string{"A"}, func(t *testing.T, f *proxyFixture) {
				f.d.Cfg.MaxFailover, f.d.Cfg.FirstByteTimeout = 0, 150*time.Millisecond
				canceled := make(chan struct{})
				var body *observedBody
				f.d.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					reader, writer := io.Pipe()
					body = &observedBody{ReadCloser: reader}
					go func() {
						<-r.Context().Done()
						writer.CloseWithError(r.Context().Err())
						close(canceled)
					}()
					return &http.Response{StatusCode: tc.code, Header: http.Header{"Content-Type": {"application/json"}}, Body: body}, nil
				})}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				req := httptest.NewRequest("POST", "/v1/messages", strings.NewReader(tc.request)).WithContext(ctx)
				req.Header.Set("Authorization", "Bearer "+memberKey)
				w := httptest.NewRecorder()
				done := make(chan struct{})
				start := time.Now()
				go func() { defer close(done); NewHandler(f.d).ServeHTTP(w, req) }()
				time.Sleep(150 * time.Millisecond)
				synctest.Wait()
				select {
				case <-done:
				default:
					cancel()
					<-done
					t.Fatal("response body read still blocked after FirstByteTimeout")
				}
				requireErrorType(t, w, 502, "api_error")
				if time.Since(start) != 150*time.Millisecond || body == nil || !body.closed.Load() {
					t.Fatal("response body timeout did not bound read and close upstream body")
				}
				<-canceled
				requireUsage(t, f, "timeout", 0, 0)
				snap, _ := f.p.Get("A")
				if snap.LastError != "upstream response read error" {
					t.Errorf("response body timeout reason = %q", snap.LastError)
				}
			})
		})
	}
}
func TestClientCancelBeforeFirstEvent(t *testing.T) {
	withProxy(t, []string{"A"}, func(t *testing.T, f *proxyFixture) {
		var calls atomic.Int64
		canceled := make(chan struct{})
		var body *observedBody
		f.d.HTTP = hangingTransport(nil, &calls, canceled, &body)
		ctx, cancel := context.WithCancel(t.Context())
		req := httptest.NewRequest("POST", "/v1/messages", strings.NewReader(streamRequest)).WithContext(ctx)
		req.Header.Set("Authorization", "Bearer "+memberKey)
		w := httptest.NewRecorder()
		done := make(chan struct{})
		go func() { defer close(done); NewHandler(f.d).ServeHTTP(w, req) }()
		synctest.Wait()
		cancel()
		<-done
		if calls.Load() != 1 || body == nil || !body.closed.Load() || w.Body.Len() != 0 {
			t.Fatal("pre-output cancel failed to close body or wrote a response")
		}
		<-canceled
		requireUsage(t, f, "canceled", 0, 0)
		snap, _ := f.p.Get("A")
		if snap.State != pool.Active {
			t.Fatal("client cancellation penalized account")
		}
	})
}

type brokenReader struct{}

func (brokenReader) Read([]byte) (int, error) { return 0, errors.New("upstream read failure") }
func TestPartialStreamEndsWithParseableError(t *testing.T) {
	for _, tc := range []struct {
		name, status, message string
		broken, idle          bool
	}{
		{name: "EOF", status: "upstream_error", message: "upstream stream ended unexpectedly"},
		{name: "read failure", status: "upstream_error", message: "upstream stream ended unexpectedly", broken: true},
		{name: "idle timeout", status: "timeout", message: "upstream idle timeout", idle: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withProxy(t, []string{"A", "B"}, func(t *testing.T, f *proxyFixture) {
				first := mockupstream.DefaultStreamEvents("mock-model")[0]
				const partial = "event: content_block_delta\ndata: {\"delta\":"
				var calls atomic.Int64
				var body *observedBody
				if tc.idle {
					f.d.Cfg.StreamIdleTimeout = 150 * time.Millisecond
					f.d.HTTP = hangingTransport([]string{first, partial}, &calls, make(chan struct{}), &body)
				} else {
					f.d.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
						calls.Add(1)
						var source io.Reader = strings.NewReader(first + partial)
						if tc.broken {
							source = io.MultiReader(source, brokenReader{})
						}
						body = &observedBody{ReadCloser: io.NopCloser(source)}
						return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: body}, nil
					})}
				}
				w := f.request("POST", "/v1/messages", streamRequest)
				if w.Code != 200 || calls.Load() != 1 || body == nil || !body.closed.Load() {
					t.Fatal("partial stream was retried or left open")
				}
				reader := bufio.NewReader(w.Body)
				errorEvents := 0
				for {
					event, err := PeekFirstEvent(reader, 1<<20)
					if errors.Is(err, io.EOF) {
						break
					}
					if err != nil {
						t.Fatalf("parse downstream SSE: %v", err)
					}
					if event.Name == "error" {
						errorEvents++
						var payload struct {
							Type  string
							Error struct{ Type, Message string }
						}
						if json.Unmarshal(event.Data, &payload) != nil || payload.Type != "error" || payload.Error.Type != "api_error" || payload.Error.Message != tc.message {
							t.Fatal("terminal error event has invalid JSON payload")
						}
					}
				}
				if errorEvents != 1 {
					t.Errorf("parseable SSE error events = %d, want 1", errorEvents)
				}
				requireUsage(t, f, tc.status, 42, 0)
			})
		})
	}
}
func TestStreamTerminationAndBodyClosure(t *testing.T) {
	for _, tc := range []struct {
		name, suffix string
		broken       bool
		want         string
	}{
		{name: "early EOF", want: "upstream_error"},
		{name: "read failure", broken: true, want: "upstream_error"},
		{name: "upstream error after output", suffix: "event: error\ndata: {\"error\":{\"type\":\"overloaded_error\"}}\n\n", want: "upstream_error"},
		{name: "normal stop", suffix: "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n", want: "ok"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withProxy(t, []string{"A", "B"}, func(t *testing.T, f *proxyFixture) {
				var calls int
				var body *observedBody
				f.d.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					calls++
					var source io.Reader = strings.NewReader(mockupstream.DefaultStreamEvents("mock-model")[0] + tc.suffix)
					if tc.broken {
						source = io.MultiReader(source, brokenReader{})
					}
					body = &observedBody{ReadCloser: io.NopCloser(source)}
					return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: body}, nil
				})}
				w := f.request("POST", "/v1/messages", streamRequest)
				if w.Code != 200 || calls != 1 || body == nil || !body.closed.Load() {
					t.Fatal("pump response was retried or left open")
				}
				if tc.want != "ok" && !strings.Contains(w.Body.String(), "event: error\n") {
					t.Fatal("stream failure was not surfaced as SSE error")
				}
				row := requireUsage(t, f, tc.want, 42, 0)
				if tc.want == "upstream_error" {
					snap, _ := f.p.Get(row.AccountID)
					if snap.LastError != "upstream stream error" {
						t.Errorf("stream termination reason = %q", snap.LastError)
					}
				}
			})
		})
	}
}
func TestFailoverUsesFreshMeter(t *testing.T) {
	withProxy(t, []string{"A", "B"}, func(t *testing.T, f *proxyFixture) {
		var calls int
		f.d.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			event := "event: error\ndata: {\"error\":{\"type\":\"overloaded_error\"}}\n\n"
			if calls == 2 {
				event = strings.Join(mockupstream.DefaultStreamEvents("mock-model"), "")
			}
			return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(event))}, nil
		})}
		w := f.request("POST", "/v1/messages", streamRequest)
		if w.Code != 200 || strings.Contains(w.Body.String(), "overloaded_error") || calls != 2 {
			t.Fatalf("meter or first event leaked into retry: %q", w.Body.String())
		}
		requireUsage(t, f, "ok", 42, 5)
	})
}
func TestLateUnauthorizedUsesLeaseCredentialVersion(t *testing.T) {
	withProxy(t, []string{"A"}, func(t *testing.T, f *proxyFixture) {
		f.d.Cfg.MaxFailover = 0
		f.d.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			f.p.UpdateToken("A", "new-access", "new-refresh", time.Now().Add(time.Hour), 2)
			return &http.Response{StatusCode: 401, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"error":"old credential"}`))}, nil
		})}
		w := f.request("POST", "/v1/messages", jsonRequest)
		if w.Code != 401 {
			t.Fatalf("late 401 response=%d", w.Code)
		}
		synctest.Wait()
		snap, _ := f.p.Get("A")
		if snap.State != pool.Active || f.m.RefreshCount("A") != 1 {
			t.Fatal("late 401 invalidated a newer credential")
		}
		lease, err := f.p.Acquire(t.Context(), "", nil)
		if err != nil {
			t.Fatal("healthy renewed account became unavailable")
		}
		defer lease.Release(0)
		if lease.AccessToken != "new-access" {
			t.Fatal("late 401 replaced renewed credential")
		}
	})
}
func TestRequestMetricsAndDroppedUsage(t *testing.T) {
	withProxy(t, []string{"A"}, func(t *testing.T, f *proxyFixture) {
		f.usage.drop = true
		w := f.request("POST", "/v1/messages", jsonRequest)
		if w.Code != 200 {
			t.Fatalf("usage drop affected response: %d", w.Code)
		}
		var out bytes.Buffer
		f.d.Metrics.WriteText(&out)
		for _, sample := range []string{"fp_requests_total{status=\"ok\"} 1\n", "fp_upstream_responses_total{code=\"200\"} 1\n", "fp_usage_dropped_total 1\n"} {
			if !strings.Contains(out.String(), sample) {
				t.Errorf("missing metric %q in %q", sample, out.String())
			}
		}
	})
}
func TestWriteErrorAndUpstreamClient(t *testing.T) {
	for _, tc := range []struct {
		method, path, allow string
		status              int
	}{
		{"GET", "/v1/messages", "POST", 405},
		{"GET", "/v1/messages/count_tokens", "POST", 405},
		{"POST", "/v1/models", "GET, HEAD", 405},
		{"GET", "/v1/unknown", "", 404},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			w := httptest.NewRecorder()
			NewHandler(Deps{}).ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
			requireErrorType(t, w, tc.status, "invalid_request_error")
			if w.Header().Get("Allow") != tc.allow {
				t.Fatalf("Allow = %q, want %q", w.Header().Get("Allow"), tc.allow)
			}
		})
	}
	w := httptest.NewRecorder()
	WriteError(w, 400, "invalid_request_error", "quote \" and newline\n")
	requireErrorType(t, w, 400, "invalid_request_error")
	if w.Header().Get("Content-Type") != "application/json" {
		t.Fatal("error content type not JSON")
	}
	client := NewUpstreamClient(config.Config{FirstByteTimeout: 123 * time.Millisecond})
	transport, ok := client.Transport.(*http.Transport)
	if !ok {
		t.Fatal("upstream client has no configured transport")
	}
	if transport.MaxIdleConns != 1024 || transport.MaxIdleConnsPerHost != 512 || transport.IdleConnTimeout != 90*time.Second || transport.ResponseHeaderTimeout != 123*time.Millisecond || !transport.ForceAttemptHTTP2 || client.Timeout != 0 {
		t.Fatal("upstream transport timeouts or pooling differ from brief")
	}
}

func TestStoppedReaderReleasesLeaseWithoutPenalty(t *testing.T) {
	canceled := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(canceled)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\ndata: {}\n\n")
		w.(http.Flusher).Flush()
		chunk := strings.Repeat("x", 32768)
		for {
			if _, err := io.WriteString(w, chunk); err != nil {
				return
			}
			w.(http.Flusher).Flush()
			if r.Context().Err() != nil {
				return
			}
		}
	}))
	defer upstream.Close()
	p := pool.New(pool.Options{DefaultCap: 1})
	p.Upsert(pool.AccountInit{ID: "socket", State: pool.Active, AccessToken: "access", AccessExp: time.Now().Add(time.Hour)})
	up := config.DefaultUpstream()
	up.MessagesURL = upstream.URL
	d := Deps{Pool: p, Members: NewMembers([]store.MemberRow{memberRow()}), Models: func() *ModelMap { return NewModelMap([]store.ModelRow{{Alias: "alias", Upstream: "model"}}) }, Upstream: func() config.Upstream { return up }, HTTP: &http.Client{}, Cfg: config.Config{BodyLimit: 1 << 20, FirstByteTimeout: time.Second, StreamIdleTimeout: time.Minute}, Metrics: metrics.NewRegistry(), Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Usage: &usageCollector{}}
	server := httptest.NewServer(NewHandler(d))
	defer server.Close()
	conn, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, err = fmt.Fprintf(conn, "POST /v1/messages HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer %s\r\nContent-Length: %d\r\n\r\n%s", memberKey, len(streamRequest), streamRequest)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-canceled:
	case <-time.After(20 * time.Second):
		t.Fatal("stopped reader did not cancel upstream")
	}
	deadline := time.Now().Add(time.Second)
	for p.Stats().Inflight != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	snap, _ := p.Get("socket")
	if p.Stats().Inflight != 0 || snap.State != pool.Active {
		t.Fatalf("lease or account state: %+v %+v", p.Stats(), snap)
	}
}

func TestNonStreamingStoppedReaderReleasesLeaseWithoutPenalty(t *testing.T) {
	body := `{"content":[{"type":"text","text":"` + strings.Repeat("x", 16<<20) + `"}],"usage":{"input_tokens":7,"output_tokens":11}}`
	upstreamSent := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(upstreamSent)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	}))
	defer upstream.Close()
	p := pool.New(pool.Options{DefaultCap: 1})
	p.Upsert(pool.AccountInit{ID: "socket", State: pool.Active, AccessToken: "access", AccessExp: time.Now().Add(time.Hour)})
	up := config.DefaultUpstream()
	up.MessagesURL = upstream.URL
	usage := &usageCollector{}
	d := Deps{
		Pool: p, Members: NewMembers([]store.MemberRow{memberRow()}),
		Models:   func() *ModelMap { return NewModelMap([]store.ModelRow{{Alias: "alias", Upstream: "model"}}) },
		Upstream: func() config.Upstream { return up }, HTTP: &http.Client{},
		Cfg:     config.Config{BodyLimit: 1 << 20, FirstByteTimeout: 5 * time.Second},
		Metrics: metrics.NewRegistry(), Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Usage: usage,
	}
	done := make(chan struct{})
	handler := NewHandler(d)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(done)
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	conn, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.(*net.TCPConn).SetReadBuffer(1024); err != nil {
		t.Fatal(err)
	}
	request := `{"model":"alias","stream":false,"messages":[{"role":"user","content":"hello"}]}`
	_, err = fmt.Fprintf(conn, "POST /v1/messages HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer %s\r\nContent-Length: %d\r\n\r\n%s", memberKey, len(request), request)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-upstreamSent:
	case <-time.After(5 * time.Second):
		t.Fatal("upstream response did not finish")
	}
	if p.Stats().Inflight != 1 {
		t.Fatal("request did not hold a lease while the client stopped reading")
	}
	select {
	case <-done:
	case <-time.After(downstreamWriteTimeout + 5*time.Second):
		t.Fatal("non-streaming stopped reader did not release its lease")
	}
	snap, _ := p.Get("socket")
	if p.Stats().Inflight != 0 || snap.State != pool.Active || snap.LastError != "" {
		t.Fatalf("lease or account state: %+v %+v", p.Stats(), snap)
	}
	rows := usage.records()
	if len(rows) != 1 || rows[0].Status != "canceled" || rows[0].HTTPStatus != 200 || rows[0].Input != 7 || rows[0].Output != 11 {
		t.Fatalf("stopped reader usage = %+v", rows)
	}
	lease, err := p.Acquire(t.Context(), "", nil)
	if err != nil {
		t.Fatalf("account unavailable after stopped reader: %v", err)
	}
	lease.Release(0)
}
