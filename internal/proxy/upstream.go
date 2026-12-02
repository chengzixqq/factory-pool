package proxy

import (
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"factorypool/internal/config"
	"factorypool/internal/pool"
)

const maxResponseBody = 64 << 20

var errFirstByteTimeout = errors.New("upstream first byte timeout")

func NewUpstreamClient(cfg config.Config) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConns:          1024,
			MaxIdleConnsPerHost:   512,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: time.Second,
			ResponseHeaderTimeout: cfg.FirstByteTimeout,
			ForceAttemptHTTP2:     true,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func retryAfter(value string) time.Duration {
	if seconds, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64); err == nil && seconds >= 0 {
		const maxSeconds = int64((1<<63 - 1) / time.Second)
		return time.Duration(min(seconds, maxSeconds)) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil {
		return max(0, time.Until(at))
	}
	return 0
}

func classifyResponse(code int, body []byte, up config.Upstream, retry string) (pool.Outcome, bool) {
	quota := false
	if code == 429 || code == 403 {
		lower := strings.ToLower(string(body))
		for _, pattern := range up.QuotaPatterns {
			if pattern != "" && strings.Contains(lower, strings.ToLower(pattern)) {
				quota = true
				break
			}
		}
	}
	outcome := pool.Outcome{RetryAfter: retryAfter(retry), Message: "upstream " + strconv.Itoa(code)}
	switch {
	case code == 402 || quota:
		outcome.Kind = pool.Quota
		if code != 429 {
			outcome.RetryAfter = 0
		}
		if outcome.RetryAfter <= 0 {
			outcome.RetryAfter, _ = time.ParseDuration(up.QuotaCooldown)
		}
	case code == 401:
		outcome.Kind = pool.Unauthorized
	case code == 403:
		outcome.Kind = pool.Forbidden
	case code == 429:
		outcome.Kind = pool.RateLimited
	case code >= 500:
		outcome.Kind = pool.ServerError
	default:
		return pool.Outcome{}, false
	}
	return outcome, true
}

func readResponse(body io.Reader) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(body, maxResponseBody+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxResponseBody {
		return nil, errors.New("upstream response exceeds byte limit")
	}
	return data, nil
}

func copyResponseHeaders(dst, src http.Header) {
	excluded := map[string]bool{
		"Connection": true, "Proxy-Connection": true, "Keep-Alive": true,
		"Proxy-Authenticate": true, "Proxy-Authorization": true, "Te": true,
		"Trailer": true, "Transfer-Encoding": true, "Upgrade": true, "Content-Length": true,
	}
	for _, value := range src.Values("Connection") {
		for token := range strings.SplitSeq(value, ",") {
			excluded[http.CanonicalHeaderKey(strings.TrimSpace(token))] = true
		}
	}
	for key, values := range src {
		if !excluded[http.CanonicalHeaderKey(key)] {
			dst[key] = append([]string(nil), values...)
		}
	}
}
