// Package mockupstream provides a local Factory upstream for integration tests.
package mockupstream

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

type Behavior struct {
	Status                              int
	RetryAfter, Body                    string
	Events                              []string // Complete SSE event text, including its trailing blank line.
	EventGap, FirstByteDelay, PingEvery time.Duration
	HangAfterEvents                     int // A positive value hangs after this many scripted events.
}

type Recorded struct {
	Path     string
	Header   http.Header
	Body     []byte
	Identity string
	Canceled bool
}

type accessGrant struct {
	identity string
	expires  int64
}

type deviceGrant struct {
	userCode string
	identity string
	approved bool
	expires  time.Time
}

type tokenResponse struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	ExpiresIn    int64  `json:"expires_in"`
}

type Server struct {
	URL string

	server *httptest.Server
	cancel context.CancelFunc
	mu     sync.Mutex
	ttl    time.Duration

	refresh       map[string]string
	consumed      map[string]string
	access        map[string]accessGrant
	devices       map[string]deviceGrant
	scripts       map[string]Behavior
	drops         map[string]int
	counts        map[string]int
	requests      []Recorded
	discardBodies bool
}

func New() *Server {
	s := &Server{
		ttl:      8 * time.Hour,
		refresh:  make(map[string]string),
		consumed: make(map[string]string),
		access:   make(map[string]accessGrant),
		devices:  make(map[string]deviceGrant),
		scripts:  make(map[string]Behavior),
		drops:    make(map[string]int),
		counts:   make(map[string]int),
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	s.server = httptest.NewUnstartedServer(http.HandlerFunc(s.serveHTTP))
	s.server.Config.BaseContext = func(net.Listener) context.Context { return ctx }
	s.server.Start()
	s.URL = s.server.URL
	return s
}

func (s *Server) Close() {
	s.cancel()
	s.server.Close()
}

func (s *Server) Issue(identity string) (refreshToken string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	refreshToken = rand.Text()
	s.refresh[refreshToken] = identity
	return refreshToken
}

func (s *Server) SetTokenTTL(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ttl = d
}

// SetDiscardRequestBodies omits bodies from future Recorded entries.
// Request handling and the rest of each entry are unaffected.
func (s *Server) SetDiscardRequestBodies(discard bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.discardBodies = discard
}

func (s *Server) Script(identity string, b Behavior) {
	b.Events = slices.Clone(b.Events)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.scripts[identity] = b
}

func (s *Server) DropAfterRotate(identity string, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.drops[identity] = n
}

// RefreshCount counts token requests for an identity, including reused tokens
// and dropped responses. Unknown credentials cannot be attributed to an identity.
func (s *Server) RefreshCount(identity string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.counts[identity]
}

// Requests returns a detached snapshot of all requests received so far.
func (s *Server) Requests() []Recorded {
	s.mu.Lock()
	defer s.mu.Unlock()
	requests := slices.Clone(s.requests)
	for i := range requests {
		requests[i].Header = requests[i].Header.Clone()
		requests[i].Body = slices.Clone(requests[i].Body)
	}
	return requests
}

func (s *Server) ApproveDevice(userCode, identity string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for code, grant := range s.devices {
		if grant.userCode == userCode {
			grant.identity, grant.approved = identity, true
			s.devices[code] = grant
			return
		}
	}
}

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	identity, authorized := s.authorize(r.Header.Get("Authorization"))
	s.mu.Lock()
	index := len(s.requests)
	recordedBody := body
	if s.discardBodies {
		recordedBody = nil
	}
	s.requests = append(s.requests, Recorded{
		Path: r.URL.Path, Header: r.Header.Clone(), Body: recordedBody, Identity: identity,
	})
	s.mu.Unlock()
	canceled := false
	defer func() {
		if canceled || r.Context().Err() != nil {
			s.mu.Lock()
			s.requests[index].Canceled = true
			s.mu.Unlock()
		}
	}()
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_request"})
		return
	}
	switch r.Method + " " + r.URL.Path {
	case "POST /token":
		s.token(w, r, body, index)
	case "POST /device":
		s.device(w)
	case "POST /v1/messages":
		if !authorized {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		canceled = s.messages(w, r, body, identity)
	case "POST /v1/messages/count_tokens":
		if !authorized {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]int{"input_tokens": 42})
	case "GET /models":
		if !authorized {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"data": []map[string]string{{"id": "mock-model", "type": "model"}}, "has_more": false,
		})
	default:
		http.NotFound(w, r)
	}
}

func (s *Server) authorize(header string) (string, bool) {
	parts := strings.Fields(header)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return "", false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	grant, ok := s.access[parts[1]]
	return grant.identity, ok && time.Now().Unix() < grant.expires
}

func (s *Server) token(w http.ResponseWriter, r *http.Request, body []byte, index int) {
	var request struct {
		GrantType    string `json:"grant_type"`
		RefreshToken string `json:"refresh_token"`
		ClientID     string `json:"client_id"`
		DeviceCode   string `json:"device_code"`
	}
	contentType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	var err error
	if contentType == "application/json" {
		err = json.Unmarshal(body, &request)
	} else {
		var form url.Values
		form, err = url.ParseQuery(string(body))
		request.GrantType = form.Get("grant_type")
		request.RefreshToken = form.Get("refresh_token")
		request.ClientID = form.Get("client_id")
		request.DeviceCode = form.Get("device_code")
	}
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_request"})
		return
	}
	var response tokenResponse
	var identity, tokenError string
	var drop bool
	s.mu.Lock()
	switch request.GrantType {
	case "refresh_token":
		var ok bool
		identity, ok = s.refresh[request.RefreshToken]
		if !ok {
			if owner, known := s.consumed[request.RefreshToken]; known {
				identity = owner
				s.counts[identity]++
			}
			tokenError = "invalid_grant"
			break
		}
		// Attribute every request before atomically consuming and replacing.
		s.counts[identity]++
		s.consumed[request.RefreshToken] = identity
		delete(s.refresh, request.RefreshToken)
		response = s.issueTokensLocked(identity)
		if s.drops[identity] > 0 {
			s.drops[identity]--
			drop = true
		}
	case "urn:ietf:params:oauth:grant-type:device_code":
		grant, ok := s.devices[request.DeviceCode]
		if ok && grant.approved {
			identity = grant.identity
			s.counts[identity]++
		}
		switch {
		case !ok:
			tokenError = "invalid_grant"
		case !time.Now().Before(grant.expires):
			tokenError = "expired_token"
		case !grant.approved:
			tokenError = "authorization_pending"
		default:
			identity = grant.identity
			delete(s.devices, request.DeviceCode)
			response = s.issueTokensLocked(identity)
		}
	default:
		tokenError = "unsupported_grant_type"
	}
	s.requests[index].Identity = identity
	s.mu.Unlock()
	if tokenError != "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": tokenError})
		return
	}
	if drop {
		// net/http aborts the connection without logging a panic or sending headers.
		// The old refresh token has already been consumed and its replacement stored.
		panic(http.ErrAbortHandler)
	}
	writeJSON(w, http.StatusOK, response)
}

// issueTokensLocked requires s.mu and is shared by refresh and device grants.
func (s *Server) issueTokensLocked(identity string) tokenResponse {
	expires := time.Now().Add(s.ttl).Unix()
	claims, _ := json.Marshal(struct {
		Sub   string `json:"sub"`
		Email string `json:"email"`
		Exp   int64  `json:"exp"`
		JTI   string `json:"jti"`
	}{identity, identity + "@mock.test", expires, rand.Text()})
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`))
	access := header + "." + base64.RawURLEncoding.EncodeToString(claims) + "."
	refresh := rand.Text()
	s.access[access] = accessGrant{identity: identity, expires: expires}
	s.refresh[refresh] = identity
	return tokenResponse{AccessToken: access, RefreshToken: refresh, ExpiresIn: int64(s.ttl / time.Second)}
}

func (s *Server) device(w http.ResponseWriter) {
	code, userCode := rand.Text(), rand.Text()
	s.mu.Lock()
	s.devices[code] = deviceGrant{userCode: userCode, expires: time.Now().Add(600 * time.Second)}
	s.mu.Unlock()
	uri := s.URL + "/verify"
	writeJSON(w, http.StatusOK, map[string]any{
		"device_code": code, "user_code": userCode,
		"verification_uri": uri, "verification_uri_complete": uri + "?user_code=" + url.QueryEscape(userCode),
		"interval": 1, "expires_in": 600,
	})
}

func (s *Server) messages(w http.ResponseWriter, r *http.Request, body []byte, identity string) bool {
	var request struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	if err := json.Unmarshal(body, &request); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_request"})
		return false
	}
	s.mu.Lock()
	b := s.scripts[identity]
	s.mu.Unlock()
	if b.FirstByteDelay > 0 {
		timer := time.NewTimer(b.FirstByteDelay)
		defer timer.Stop()
		select {
		case <-r.Context().Done():
			return true
		case <-timer.C:
		}
	}
	if b.Status == 0 {
		b.Status = http.StatusOK
	}
	if b.RetryAfter != "" {
		w.Header().Set("Retry-After", b.RetryAfter)
	}
	if b.Body != "" || b.Status < 200 || b.Status >= 300 {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(b.Status)
		_, err := io.WriteString(w, b.Body)
		return err != nil
	}
	if !request.Stream {
		writeJSON(w, b.Status, message(request.Model))
		return false
	}
	events := b.Events
	if events == nil {
		events = DefaultStreamEvents(request.Model)
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(b.Status)
	if len(events) == 0 {
		return false
	}
	var pings <-chan time.Time
	if b.PingEvery > 0 {
		ticker := time.NewTicker(b.PingEvery)
		defer ticker.Stop()
		pings = ticker.C
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	next := timer.C
	index := 0
	for {
		select {
		case <-r.Context().Done():
			return true
		case <-pings:
			if !writeEvent(w, "event: ping\ndata: {\"type\":\"ping\"}\n\n") {
				return true
			}
		case <-next:
			if !writeEvent(w, events[index]) {
				return true
			}
			index++
			if b.HangAfterEvents > 0 && index >= b.HangAfterEvents {
				next = nil
				continue
			}
			if index == len(events) {
				return false
			}
			timer.Reset(b.EventGap)
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeEvent(w http.ResponseWriter, event string) bool {
	if _, err := io.WriteString(w, event); err != nil {
		return false
	}
	return http.NewResponseController(w).Flush() == nil
}

func message(model string) map[string]any {
	return map[string]any{
		"id": "msg_mock", "type": "message", "role": "assistant", "model": model,
		"content":     []map[string]string{{"type": "text", "text": "Hello"}},
		"stop_reason": "end_turn", "stop_sequence": nil,
		"usage": map[string]int{"input_tokens": 42, "output_tokens": 5},
	}
}

func streamEvent(name string, value any) string {
	data, _ := json.Marshal(value)
	return fmt.Sprintf("event: %s\ndata: %s\n\n", name, data)
}

func DefaultStreamEvents(model string) []string {
	start := message(model)
	start["content"] = []any{}
	start["stop_reason"] = nil
	start["usage"] = map[string]int{"input_tokens": 42, "output_tokens": 0}
	return []string{
		streamEvent("message_start", map[string]any{"type": "message_start", "message": start}),
		streamEvent("content_block_start", map[string]any{
			"type": "content_block_start", "index": 0, "content_block": map[string]string{"type": "text", "text": ""},
		}),
		streamEvent("content_block_delta", map[string]any{
			"type": "content_block_delta", "index": 0, "delta": map[string]string{"type": "text_delta", "text": "Hello"},
		}),
		streamEvent("content_block_stop", map[string]any{"type": "content_block_stop", "index": 0}),
		streamEvent("message_delta", map[string]any{
			"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn", "stop_sequence": nil},
			"usage": map[string]int{"output_tokens": 5},
		}),
		streamEvent("message_stop", map[string]string{"type": "message_stop"}),
	}
}
