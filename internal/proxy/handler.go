package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"factorypool/internal/config"
	"factorypool/internal/metrics"
	"factorypool/internal/pool"
	"factorypool/internal/store"
)

type UsageSink interface{ RecordUsage(store.UsageRecord) bool }

type Deps struct {
	Pool     *pool.Pool
	Members  *Members
	Models   func() *ModelMap
	Upstream func() config.Upstream
	Usage    UsageSink
	HTTP     *http.Client
	Cfg      config.Config
	Metrics  *metrics.Registry
	Log      *slog.Logger
}

type handler struct{ d Deps }

type requestResult struct {
	status  string
	code    int
	account string
	meter   Meter
	retry   bool
	header  http.Header
	body    []byte
}

func NewHandler(d Deps) http.Handler {
	if d.HTTP == nil {
		d.HTTP = NewUpstreamClient(d.Cfg)
	}
	if d.Metrics == nil {
		d.Metrics = metrics.NewRegistry()
	}
	h := &handler{d: d}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/messages", h.serve)
	mux.HandleFunc("POST /v1/messages/count_tokens", h.serve)
	mux.HandleFunc("GET /v1/models", h.serve)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		status := http.StatusNotFound
		switch r.URL.Path {
		case "/v1/messages", "/v1/messages/count_tokens":
			w.Header().Set("Allow", "POST")
			status = http.StatusMethodNotAllowed
		case "/v1/models":
			w.Header().Set("Allow", "GET, HEAD")
			status = http.StatusMethodNotAllowed
		}
		WriteError(w, status, "invalid_request_error", http.StatusText(status))
	})
	return mux
}

func (h *handler) serve(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	result := requestResult{status: "client_error", code: 400}
	var memberID, model string
	defer func() {
		h.d.Metrics.Counter("fp_requests_total", "status", result.status).Inc()
		if memberID == "" || h.d.Usage == nil || r.URL.Path == "/v1/models" {
			return
		}
		record := store.UsageRecord{
			At: started.Unix(), MemberID: memberID, AccountID: result.account, Model: model,
			Status: result.status, HTTPStatus: result.code,
			Input: result.meter.Input, Output: result.meter.Output,
			CacheRead: result.meter.CacheRead, CacheWrite: result.meter.CacheWrite,
			DurationMS: time.Since(started).Milliseconds(),
		}
		if !h.d.Usage.RecordUsage(record) {
			h.d.Metrics.Counter("fp_usage_dropped_total").Inc()
		}
	}()
	mem, ok := h.d.Members.Authenticate(r)
	if !ok {
		result.code = 401
		WriteError(w, result.code, "authentication_error", "invalid API key")
		return
	}
	memberID = mem.ID
	release, err := h.d.Members.Begin(mem)
	if err != nil {
		var re *RequestError
		if errors.As(err, &re) {
			result.code = re.Status
			WriteError(w, re.Status, re.Type, re.Message)
		}
		return
	}
	defer release()
	if r.URL.Path == "/v1/models" {
		h.models(w)
		result.status, result.code = "ok", 200
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, h.d.Cfg.BodyLimit))
	if err != nil {
		if r.Context().Err() != nil {
			result.status, result.code = "canceled", 0
			return
		}
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			result.code = 413
			WriteError(w, 413, "request_too_large", "request body exceeds byte limit")
		} else {
			WriteError(w, 400, "invalid_request_error", "could not read request body")
		}
		return
	}
	up := h.d.Upstream()
	rewritten, err := Rewrite(body, r.Header, h.d.Models(), up)
	if err != nil {
		var re *RequestError
		if errors.As(err, &re) {
			result.code = re.Status
			WriteError(w, re.Status, re.Type, re.Message)
		}
		return
	}
	model = rewritten.Model
	target := up.MessagesURL
	if r.URL.Path == "/v1/messages/count_tokens" {
		if up.CountTokensURL == "" {
			var fields map[string]json.RawMessage
			_ = json.Unmarshal(body, &fields)
			size := len(fields["system"]) + len(fields["messages"]) + len(fields["tools"])
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(map[string]int{"input_tokens": (size + 3) / 4}); err != nil {
				result.status, result.code = "canceled", 200
			} else {
				result.status, result.code = "ok", 200
			}
			return
		}
		target = up.CountTokensURL
		rewritten.Stream = false
	}
	stickyKey := ""
	if rewritten.SessionID != "" {
		stickyKey = mem.ID + ":" + rewritten.SessionID
	}
	result = h.forward(w, r, rewritten, up, target, stickyKey)
}

func (h *handler) models(w http.ResponseWriter) {
	type model struct {
		Type        string `json:"type"`
		ID          string `json:"id"`
		DisplayName string `json:"display_name"`
		CreatedAt   string `json:"created_at"`
	}
	listed := h.d.Models().Listed()
	data := make([]model, 0, len(listed))
	var first, last *string
	for _, alias := range listed {
		data = append(data, model{"model", alias, alias, "2025-01-01T00:00:00Z"})
	}
	if len(listed) > 0 {
		first, last = &listed[0], &listed[len(listed)-1]
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(struct {
		Data    []model `json:"data"`
		HasMore bool    `json:"has_more"`
		First   *string `json:"first_id"`
		Last    *string `json:"last_id"`
	}{Data: data, First: first, Last: last})
}

func (h *handler) forward(w http.ResponseWriter, r *http.Request, rewritten Rewritten, up config.Upstream, target, stickyKey string) requestResult {
	var tried []string
	var last requestResult
	for attempt := 0; attempt <= h.d.Cfg.MaxFailover; attempt++ {
		lease, err := h.d.Pool.Acquire(r.Context(), stickyKey, tried)
		if err != nil {
			if r.Context().Err() != nil {
				return requestResult{status: "canceled"}
			}
			WriteError(w, 529, "overloaded_error", "account pool overloaded")
			return requestResult{status: "overloaded", code: 529}
		}
		tried = append(tried, lease.AccountID)
		last = h.attempt(w, r, rewritten, up, target, lease, attempt < h.d.Cfg.MaxFailover)
		if !last.retry {
			return last
		}
	}
	if r.Context().Err() != nil {
		last.status, last.code = "canceled", 0
		return last
	}
	if last.header == nil {
		WriteError(w, last.code, "api_error", "upstream request failed")
	} else {
		copyResponseHeaders(w.Header(), last.header)
		w.WriteHeader(last.code)
		if _, err := w.Write(last.body); err != nil {
			last.status = "canceled"
		}
	}
	return last
}

func (h *handler) attempt(w http.ResponseWriter, r *http.Request, rewritten Rewritten, up config.Upstream, target string, lease *pool.Lease, canRetry bool) (result requestResult) {
	result = requestResult{status: "upstream_error", code: 502, account: lease.AccountID}
	// Each attempt owns its meter and releases exactly the tokens it observed.
	defer func() { lease.Release(result.meter.Input + result.meter.Output) }()
	ctx, cancel := context.WithCancelCause(r.Context())
	defer cancel(nil)
	var timer *time.Timer
	if h.d.Cfg.FirstByteTimeout > 0 {
		timer = time.AfterFunc(h.d.Cfg.FirstByteTimeout, func() { cancel(errFirstByteTimeout) })
		defer timer.Stop()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(rewritten.Body))
	var resp *http.Response
	if err == nil {
		req.Header = UpstreamHeaders(r.Header, up, lease.AccessToken)
		resp, err = h.d.HTTP.Do(req)
	}
	if err != nil {
		if r.Context().Err() != nil {
			result.status, result.code = "canceled", 0
			return result
		}
		if errors.Is(context.Cause(ctx), errFirstByteTimeout) {
			result.status = "timeout"
		}
		lease.Report(pool.Outcome{Kind: pool.Network, Message: "network error"})
		result.retry = true
		return result
	}
	defer resp.Body.Close()
	h.d.Metrics.Counter("fp_upstream_responses_total", "code", strconv.Itoa(resp.StatusCode)).Inc()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 && rewritten.Stream {
		reader := bufio.NewReader(resp.Body)
		event, err := PeekFirstEvent(reader, 1<<20)
		if timer != nil {
			timer.Stop()
		}
		if r.Context().Err() != nil {
			result.status, result.code = "canceled", 0
			return result
		}
		if err != nil || context.Cause(ctx) != nil {
			if errors.Is(context.Cause(ctx), errFirstByteTimeout) {
				result.status = "timeout"
			}
			lease.Report(pool.Outcome{Kind: pool.ServerError, Message: "upstream stream read error"})
			result.retry = true
			return result
		}
		firstError := event.Name == "error"
		if firstError && canRetry {
			lease.Report(pool.Outcome{Kind: pool.ServerError, Message: "upstream SSE error"})
			result.code, result.header, result.body, result.retry = resp.StatusCode, resp.Header.Clone(), event.Raw, true
			return result
		}
		copyResponseHeaders(w.Header(), resp.Header)
		result.code = resp.StatusCode
		w.WriteHeader(result.code)
		_, pumpErr := Pump(r.Context(), w, reader, event.Raw, h.d.Cfg.StreamIdleTimeout, &result.meter)
		// Cancel immediately on every Pump return, including idle and read failures,
		// before writing a terminal error to a possibly slow downstream connection.
		cancel(nil)
		switch {
		case errors.Is(pumpErr, ErrClientGone) || r.Context().Err() != nil:
			result.status = "canceled"
		case errors.Is(pumpErr, ErrIdleTimeout):
			result.status = "timeout"
			lease.Report(pool.Outcome{Kind: pool.ServerError, Message: "idle timeout"})
			_, _ = io.WriteString(w, "\n\n")
			WriteSSEError(w, "api_error", "upstream idle timeout")
		case pumpErr != nil || !result.meter.SawStop || result.meter.ErrType != "" || firstError:
			result.status = "upstream_error"
			lease.Report(pool.Outcome{Kind: pool.ServerError, Message: "upstream stream error"})
			if result.meter.ErrType == "" && !firstError {
				_, _ = io.WriteString(w, "\n\n")
				WriteSSEError(w, "api_error", "upstream stream ended unexpectedly")
			}
		default:
			result.status = "ok"
			lease.Report(pool.Outcome{Kind: pool.OK, Message: "upstream success"})
		}
		return result
	}
	body, err := readResponse(resp.Body)
	if timer != nil {
		timer.Stop()
	}
	if r.Context().Err() != nil {
		result.status, result.code = "canceled", 0
		return result
	}
	if err != nil || context.Cause(ctx) != nil {
		if errors.Is(context.Cause(ctx), errFirstByteTimeout) {
			result.status = "timeout"
		}
		lease.Report(pool.Outcome{Kind: pool.ServerError, Message: "upstream response read error"})
		result.retry = true
		return result
	}
	result.code, result.header, result.body = resp.StatusCode, resp.Header.Clone(), body
	if outcome, retry := classifyResponse(resp.StatusCode, body, up, resp.Header.Get("Retry-After")); retry {
		lease.Report(outcome)
		result.retry = true
		return result
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		result.status, result.meter = "ok", ParseUsage(body)
		lease.Report(pool.Outcome{Kind: pool.OK, Message: "upstream success"})
	} else {
		result.status = "client_error"
	}
	controller := http.NewResponseController(w)
	defer controller.SetWriteDeadline(time.Time{})
	if err := controller.SetWriteDeadline(time.Now().Add(downstreamWriteTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		result.status = "canceled"
		return result
	}
	copyResponseHeaders(w.Header(), resp.Header)
	w.WriteHeader(result.code)
	if _, err := w.Write(body); err != nil {
		result.status = "canceled"
	}
	return result
}
