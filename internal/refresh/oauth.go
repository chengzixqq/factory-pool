package refresh

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"

	"factorypool/internal/config"
)

type TokenSet struct {
	Access, Refresh string
	Expires         time.Time
	Identity, Email string
}

var (
	ErrInvalidGrant = errors.New("invalid_grant")
	ErrNoTokenURL   = errors.New("未配置续期地址")
	errTransport    = errors.New("token endpoint request failed")
	errResponse     = errors.New("invalid token endpoint response")
)

type UncertainError struct{ Err error }

func (e *UncertainError) Error() string { return "token rotation outcome uncertain" }
func (e *UncertainError) Unwrap() error { return e.Err }

type OAuth struct {
	HTTP     *http.Client
	Upstream func() config.Upstream
	Now      func() time.Time
}

func (o *OAuth) Refresh(ctx context.Context, refreshToken string) (TokenSet, error) {
	u := o.Upstream()
	if u.TokenURL == "" {
		return TokenSet{}, ErrNoTokenURL
	}
	fields := map[string]string{"grant_type": "refresh_token", "refresh_token": refreshToken}
	if u.ClientID != "" {
		fields["client_id"] = u.ClientID
	}
	contentType := "application/json"
	var data []byte
	switch u.TokenFormat {
	case "", "json":
		data, _ = json.Marshal(fields)
	case "form":
		values := url.Values{}
		for key, value := range fields {
			values.Set(key, value)
		}
		data = []byte(values.Encode())
		contentType = "application/x-www-form-urlencoded"
	default:
		return TokenSet{}, errors.New("unsupported token format")
	}

	var sent atomic.Bool
	trace := &httptrace.ClientTrace{
		WroteHeaders: func() { sent.Store(true) },
		WroteRequest: func(httptrace.WroteRequestInfo) { sent.Store(true) },
	}
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), http.MethodPost, u.TokenURL, bytes.NewReader(data))
	if err != nil {
		return TokenSet{}, errors.New("invalid token URL")
	}
	req.Header.Set("Content-Type", contentType)
	var client http.Client
	if o.HTTP != nil {
		client = *o.HTTP
	}
	if client.Timeout == 0 {
		client.Timeout = 30 * time.Second
	}
	// A redirect could replay a one-use credential or forward it to another host.
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		if sent.Load() {
			return TokenSet{}, &UncertainError{errTransport}
		}
		if ctx.Err() != nil {
			return TokenSet{}, ctx.Err()
		}
		return TokenSet{}, errTransport
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if (resp.StatusCode == 400 || resp.StatusCode == 401) && bytes.Contains(body, []byte("invalid_grant")) {
			return TokenSet{}, ErrInvalidGrant
		}
		return TokenSet{}, fmt.Errorf("token endpoint HTTP %d", resp.StatusCode)
	}
	var payload struct {
		Access    string          `json:"access_token"`
		Refresh   string          `json:"refresh_token"`
		ExpiresIn json.RawMessage `json:"expires_in"`
	}
	if err != nil || json.Unmarshal(body, &payload) != nil || payload.Access == "" || payload.Refresh == "" {
		return TokenSet{}, &UncertainError{errResponse}
	}
	sub, email, exp, _ := ParseJWT(payload.Access)
	now := time.Now
	if o.Now != nil {
		now = o.Now
	}
	// Malformed optional TTL metadata must not discard a valid rotated pair.
	if seconds, err := strconv.ParseInt(string(payload.ExpiresIn), 10, 64); err == nil && seconds >= 0 && seconds <= math.MaxInt64/int64(time.Second) {
		exp = now().Add(time.Duration(seconds) * time.Second)
	} else if exp.IsZero() {
		exp = now().Add(8 * time.Hour)
	}
	return TokenSet{Access: payload.Access, Refresh: payload.Refresh, Expires: exp, Identity: sub, Email: email}, nil
}
