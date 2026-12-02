// Command loadtest runs an isolated, loopback-only gateway and mock upstream.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"factorypool/internal/admin"
	"factorypool/internal/app"
	"factorypool/internal/config"
	"factorypool/internal/mockupstream"
	"factorypool/internal/proxy"
)

const bodyPrefix = `{"model":"mock-model","stream":true,"max_tokens":16,"messages":[{"role":"user","content":"Hello`
const bodySuffix = `"}]}`
const defaultBodyBytes = len(bodyPrefix) + len(bodySuffix)

type options struct {
	scenario              string
	accounts, concurrency int
	bodyBytes             int
	duration, stream      time.Duration
}

type result struct {
	OK                 int64   `json:"ok"`
	Errors             int64   `json:"errors"`
	Status529          int64   `json:"status_529"`
	P50OverheadMS      float64 `json:"p50_overhead_ms"`
	P99OverheadMS      float64 `json:"p99_overhead_ms"`
	PeakRSSMB          float64 `json:"peak_rss_mb"`
	NeedsLogin         int     `json:"needs_login"`
	RefreshBacklogPeak int     `json:"refresh_backlog_peak"`
	pass               bool
}

type management struct {
	client      *http.Client
	base, token string
}

// Never include request bodies, headers, response bodies or URLs in errors.
func (m management) call(ctx context.Context, method, path string, input, output any) error {
	var body bytes.Buffer
	if input != nil {
		if err := json.NewEncoder(&body).Encode(input); err != nil {
			return errors.New("encode management request")
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, m.base+path, &body)
	if err != nil {
		return errors.New("create management request")
	}
	req.Header.Set("Authorization", "Bearer "+m.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := m.client.Do(req)
	if err != nil {
		return errors.New("management transport failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("management %s %s returned %d", method, path, resp.StatusCode)
	}
	if output != nil {
		if err := json.NewDecoder(resp.Body).Decode(output); err != nil {
			return errors.New("decode management response")
		}
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

func parseOptions() (options, error) {
	var o options
	var streamMS int64
	flag.StringVar(&o.scenario, "scenario", "current", "current|saturate|storm|storm-reprobe|headroom|expiry|restart")
	flag.IntVar(&o.accounts, "accounts", 0, "account count (scenario default)")
	flag.IntVar(&o.concurrency, "concurrency", 0, "concurrent clients (scenario default)")
	flag.DurationVar(&o.duration, "duration", 0, "request admission duration (scenario default)")
	flag.Int64Var(&streamMS, "stream-ms", 0, "total mock stream duration in milliseconds (2000, or 100 for storm-reprobe)")
	flag.IntVar(&o.bodyBytes, "body-bytes", defaultBodyBytes, "total JSON request size in bytes, padding the user message")
	flag.Parse()
	accounts, concurrency, duration := 300, 150, time.Minute
	defaultStreamMS := int64(2000)
	switch o.scenario {
	case "current", "storm":
	case "storm-reprobe":
		duration, defaultStreamMS = 3*time.Second, 100
	case "saturate":
		accounts = 50
	case "headroom":
		accounts, concurrency, duration = 10000, 500, 2*time.Minute
	case "expiry":
		accounts, concurrency, duration = 10000, 150, 5*time.Minute
	case "restart":
		accounts, concurrency, duration = 10000, 500, 65*time.Second
	default:
		return o, errors.New("unknown scenario")
	}
	// An explicit zero is invalid. Only omitted flags receive defaults.
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "accounts":
			accounts = o.accounts
		case "concurrency":
			concurrency = o.concurrency
		case "duration":
			duration = o.duration
		case "stream-ms":
			defaultStreamMS = streamMS
		}
	})
	streamMS = defaultStreamMS
	o.accounts, o.concurrency, o.duration = accounts, concurrency, duration
	if flag.NArg() != 0 || accounts <= 0 || concurrency <= 0 || duration <= 0 || streamMS <= 0 || streamMS > math.MaxInt64/int64(time.Millisecond) {
		return o, errors.New("accounts, concurrency, duration and stream-ms must be positive, with no positional arguments")
	}
	o.stream = time.Duration(streamMS) * time.Millisecond
	if o.scenario == "storm-reprobe" && (o.stream >= reprobeDelay || o.duration >= reprobeDelay-o.stream) {
		return o, errors.New("storm-reprobe admission window plus stream must be shorter than its 5s cooldown")
	}
	if o.bodyBytes < defaultBodyBytes {
		return o, fmt.Errorf("body-bytes must be at least %d", defaultBodyBytes)
	}
	return o, nil
}

func main() {
	o, err := parseOptions()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	r, err := run(ctx, o)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := json.NewEncoder(os.Stdout).Encode(r); err != nil {
		os.Exit(1)
	}
	if !r.pass {
		os.Exit(1)
	}
}

func run(ctx context.Context, o options) (_ result, runErr error) {
	var r result
	dir, err := os.MkdirTemp("", "factory-pool-loadtest-")
	if err != nil {
		return r, err
	}
	defer func() { runErr = errors.Join(runErr, os.RemoveAll(dir)) }()
	mock := mockupstream.New()
	defer mock.Close()
	mock.SetDiscardRequestBodies(o.bodyBytes != defaultBodyBytes)
	measureRefresh := o.scenario == "expiry" || o.scenario == "restart"
	if measureRefresh {
		mock.SetTokenTTL(3 * time.Minute)
	}
	// Ignore deployment configuration, including all real credentials and URLs.
	cfg, err := config.Load(func(name string) string {
		if measureRefresh {
			switch name {
			case "FP_REFRESH_RATE":
				if value := os.Getenv(name); value != "" {
					return value
				}
				if o.scenario == "restart" {
					return "300"
				}
				return "100"
			case "FP_REFRESH_LEAD":
				if value := os.Getenv(name); value != "" {
					return value
				}
				return "1m"
			}
		}
		return ""
	})
	if err != nil {
		return r, err
	}
	cfg.DataDir, cfg.Listen, cfg.AdminToken = dir, "127.0.0.1:0", rand.Text()
	if int64(o.bodyBytes) > cfg.BodyLimit {
		return r, fmt.Errorf("body-bytes exceeds gateway limit %d", cfg.BodyLimit)
	}
	if o.scenario == "saturate" {
		cfg.QueueWait = 100 * time.Millisecond
	}
	var panics atomic.Int64
	base, shutdown, err := startGateway(cfg, &panics)
	if err != nil {
		return r, err
	}
	defer func() { runErr = errors.Join(runErr, shutdown()) }()
	transport := &http.Transport{
		Proxy: nil, MaxIdleConns: o.concurrency + 8, MaxIdleConnsPerHost: o.concurrency + 8,
		IdleConnTimeout: time.Minute,
		DialContext:     (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: o.stream + cfg.QueueWait + 30*time.Second}
	m := management{client: client, base: base, token: cfg.AdminToken}
	up := config.DefaultUpstream()
	up.MessagesURL, up.TokenURL, up.ModelsURL = mock.URL+"/v1/messages", mock.URL+"/token", mock.URL+"/models"
	up.CountTokensURL, up.DeviceAuthURL = mock.URL+"/v1/messages/count_tokens", mock.URL+"/device"
	if err := m.call(ctx, "PUT", "/admin/api/upstream", up, nil); err != nil {
		return r, err
	}
	if err := m.call(ctx, "PUT", "/admin/api/models", []map[string]any{{"alias": "mock-model", "upstream": "mock-model", "listed": true}}, nil); err != nil {
		return r, err
	}
	var member struct{ Key string }
	if err := m.call(ctx, "POST", "/admin/api/members", map[string]any{"name": "loadtest", "rpm": 0, "concurrency": 0}, &member); err != nil || member.Key == "" {
		return r, errors.New("create loadtest member failed")
	}
	delay := min(10*time.Millisecond, o.stream/10)
	events := mockupstream.DefaultStreamEvents("mock-model")
	behavior := mockupstream.Behavior{Events: events, FirstByteDelay: delay, EventGap: (o.stream - delay) / time.Duration(len(events)-1)}
	bad := make(map[string]bool)
	retrySeconds := int64(o.duration/time.Second) + 60
	if o.scenario == "storm-reprobe" {
		retrySeconds = int64(reprobeDelay / time.Second)
	}
	importStarted := time.Now()
	for start := 0; start < o.accounts; start += 500 {
		entries := make([]map[string]string, 0, min(500, o.accounts-start))
		for i := start; i < min(start+500, o.accounts); i++ {
			identity := fmt.Sprintf("loadtest-%05d", i)
			b := behavior
			if (o.scenario == "storm" || o.scenario == "storm-reprobe") && i < o.accounts*30/100 {
				bad[identity] = true
				b = mockupstream.Behavior{Status: 429, RetryAfter: strconv.FormatInt(retrySeconds, 10), Body: `{"error":{"type":"rate_limit_error"}}`}
			}
			mock.Script(identity, b)
			entries = append(entries, map[string]string{"name": identity, "refresh_token": mock.Issue(identity)})
		}
		data, err := json.Marshal(entries)
		if err != nil {
			return r, err
		}
		var imported []admin.ImportResult
		if err := m.call(ctx, "POST", "/admin/api/accounts/import", map[string]string{"text": string(data)}, &imported); err != nil {
			return r, err
		}
		if len(imported) != len(entries) {
			return r, errors.New("import count mismatch")
		}
		for _, entry := range imported {
			if entry.Error != "" || entry.AccountID == "" || entry.Replaced {
				return r, errors.New("mock account import failed")
			}
		}
	}
	fmt.Fprintf(os.Stderr, "scenario=%s accounts=%d concurrency=%d duration=%s stream=%s body_bytes=%d first_byte_delay=%s cap=%d queue_wait=%s max_failover=%d refresh_rate=%g refresh_lead=%s import_seconds=%.3f\n", o.scenario, o.accounts, o.concurrency, o.duration, o.stream, o.bodyBytes, delay, cfg.AccountConcurrency, cfg.QueueWait, cfg.MaxFailover, cfg.RefreshRate, cfg.RefreshLead, time.Since(importStarted).Seconds())
	uri := url.URL{Scheme: "file", Path: filepath.Join(dir, "pool.db"), RawQuery: "mode=ro&_pragma=busy_timeout(5000)"}
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return r, err
	}
	db.SetMaxOpenConns(1)
	defer db.Close()
	if o.scenario == "restart" {
		if err := shutdown(); err != nil {
			return r, err
		}
		if err := waitForLead(ctx, db, cfg.RefreshLead, o.accounts); err != nil {
			return r, err
		}
		reopened, stopAgain, err := startGateway(cfg, &panics)
		if err != nil {
			return r, err
		}
		defer func() { runErr = errors.Join(runErr, stopAgain()) }()
		m.base = reopened
	}
	monitor, stopMonitor := context.WithCancel(ctx)
	monitored := make(chan error, 1)
	started := time.Now()
	var cycles refreshCycles
	go func() { monitored <- sampleAccounts(monitor, db, &r, &cycles, measureRefresh, started) }()
	samples, failures, stormPass, loadErr := exercise(ctx, o, m, member.Key, delay, bad, retrySeconds, cfg.MaxFailover)
	stopMonitor()
	if err := <-monitored; err != nil {
		return r, err
	}
	if loadErr != nil {
		return r, loadErr
	}
	if ctx.Err() != nil {
		return r, errors.New("load test interrupted")
	}
	r.OK, r.Status529 = int64(len(samples)), failures["http_529"]
	for _, count := range failures {
		r.Errors += count
	}
	slices.Sort(samples)
	r.P50OverheadMS, r.P99OverheadMS = percentile(samples, .50), percentile(samples, .99)
	var overview struct {
		Stats struct {
			NeedsLogin int `json:"needs_login"`
		} `json:"stats"`
	}
	if err := m.call(ctx, "GET", "/admin/api/overview", nil, &overview); err != nil {
		return r, err
	}
	r.NeedsLogin = max(r.NeedsLogin, overview.Stats.NeedsLogin)
	if err := diagnostics(ctx, m, db, dir); err != nil {
		return r, err
	}
	r.PeakRSSMB, err = peakRSS()
	if err != nil {
		return r, err
	}
	pass := r.Errors == 0 && panics.Load() == 0 && r.OK > 0
	switch o.scenario {
	case "current":
		pass = pass && r.Status529 == 0
	case "saturate":
		pass = panics.Load() == 0 && r.Errors == r.Status529 && float64(r.OK) >= .9*float64(o.accounts*cfg.AccountConcurrency)*o.duration.Seconds()/o.stream.Seconds()
	case "storm", "storm-reprobe":
		pass = panics.Load() == 0 && stormPass
	case "headroom":
		pass = pass && r.P99OverheadMS < 5 && r.PeakRSSMB < 512
	case "expiry":
		pass = pass && r.NeedsLogin == 0 && r.RefreshBacklogPeak < 200 && cycles.minVersion >= 3 && cycles.afterFirstPeak == 0 && r.P99OverheadMS < 5
	case "restart":
		pass = pass && r.NeedsLogin == 0 && r.RefreshBacklogPeak < 200 && cycles.minVersion >= 2 && r.P99OverheadMS < 5
	}
	fmt.Fprintf(os.Stderr, "pass=%t wall_seconds=%.3f samples=%d failures=%v panics=%d\n", pass, time.Since(started).Seconds(), len(samples), failures, panics.Load())
	r.pass = pass
	return r, nil
}

// startGateway returns an idempotent shutdown that waits for the store lock
// to be released before another App opens the same data directory.
func startGateway(cfg config.Config, panics *atomic.Int64) (string, func() error, error) {
	a, err := app.New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		return "", nil, err
	}
	workers, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Run(workers) }()
	// App.Run owns the workers and store. A second loopback listener exposes
	// the same Handler because Run does not publish its ephemeral address.
	gateway := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		defer func() {
			if recover() != nil {
				panics.Add(1)
				http.Error(w, "handler panic", http.StatusInternalServerError)
			}
		}()
		a.Handler().ServeHTTP(w, req)
	}))
	gateway.Config.ErrorLog = log.New(io.Discard, "", 0)
	gateway.Start()
	return gateway.URL, sync.OnceValue(func() error {
		gateway.Close()
		stop()
		return <-done
	}), nil
}

func load(ctx context.Context, o options, client *http.Client, base, key string, delay time.Duration) (map[string]int64, []float64) {
	var mu sync.Mutex
	failures := make(map[string]int64)
	var samples []float64
	body := bodyPrefix + strings.Repeat("x", o.bodyBytes-defaultBodyBytes) + bodySuffix
	start := time.Now()
	end := start.Add(o.duration)
	var wg sync.WaitGroup
	for worker := range o.concurrency {
		wg.Go(func() {
			// Spread the initial clients over one stream to avoid synchronized bursts.
			if !pause(ctx, time.Until(start.Add(time.Duration(float64(o.stream)*float64(worker)/float64(o.concurrency))))) {
				return
			}
			for time.Now().Before(end) && ctx.Err() == nil {
				overhead, failure := request(ctx, client, base, key, body, delay)
				mu.Lock()
				if failure == "" {
					samples = append(samples, overhead)
				} else {
					failures[failure]++
				}
				mu.Unlock()
				// Bound rejected-request traffic and its mock/usage history.
				if failure != "" && !pause(ctx, min(100*time.Millisecond, time.Until(end))) {
					return
				}
			}
		})
	}
	wg.Wait()
	return failures, samples
}

func request(ctx context.Context, client *http.Client, base, key, body string, delay time.Duration) (float64, string) {
	var firstByte time.Time
	trace := &httptrace.ClientTrace{GotFirstResponseByte: func() { firstByte = time.Now() }}
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), "POST", base+"/v1/messages", strings.NewReader(body))
	if err != nil {
		return 0, "request"
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return 0, "transport"
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, resp.Body)
		return 0, "http_" + strconv.Itoa(resp.StatusCode)
	}
	// Feed the same streaming meter used by the proxy. A truncated or error
	// SSE response must not count as success just because its HTTP status is 200.
	var meter proxy.Meter
	buffer := make([]byte, 4096)
	for {
		n, readErr := resp.Body.Read(buffer)
		meter.Feed(buffer[:n])
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return 0, "stream_read"
		}
	}
	if !meter.SawStop || meter.ErrType != "" || firstByte.IsZero() {
		return 0, "stream_invalid"
	}
	return float64(firstByte.Sub(start)-delay) / float64(time.Millisecond), ""
}

func pause(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(max(d, 0))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func percentile(samples []float64, quantile float64) float64 {
	if len(samples) == 0 {
		return 0
	}
	return samples[int(math.Ceil(quantile*float64(len(samples))))-1]
}

func diagnostics(ctx context.Context, m management, db *sql.DB, dir string) error {
	req, err := http.NewRequestWithContext(ctx, "GET", m.base+"/metrics", nil)
	if err != nil {
		return errors.New("create metrics request failed")
	}
	req.Header.Set("Authorization", "Bearer "+m.token)
	resp, err := m.client.Do(req)
	if err != nil {
		return errors.New("metrics transport failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return errors.New("metrics request failed")
	}
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "fp_store_async_") || strings.HasPrefix(line, "fp_usage_dropped_total") || strings.HasPrefix(line, "fp_refresh_total") {
			fmt.Fprintln(os.Stderr, line)
		}
	}
	if err := scanner.Err(); err != nil {
		return errors.New("metrics read failed")
	}
	var usage, daily, refreshed int
	if err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM usage), (SELECT count(*) FROM usage_daily), (SELECT count(*) FROM accounts WHERE cred_version > 1)`).Scan(&usage, &daily, &refreshed); err != nil {
		return errors.New("database diagnostics failed")
	}
	var size int64
	for _, name := range []string{"pool.db", "pool.db-wal", "pool.db-shm"} {
		info, err := os.Stat(filepath.Join(dir, name))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		size += info.Size()
	}
	fmt.Fprintf(os.Stderr, "usage_rows=%d usage_daily_rows=%d refreshed_accounts=%d database_mb=%.3f\n", usage, daily, refreshed, float64(size)/(1024*1024))
	return nil
}

func peakRSS() (float64, error) {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, err
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 3 && fields[0] == "VmHWM:" && fields[2] == "kB" {
			kb, err := strconv.ParseFloat(fields[1], 64)
			return kb / 1024, err
		}
	}
	return 0, errors.New("VmHWM is unavailable")
}
