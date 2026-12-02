package proxy

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"testing"

	"factorypool/internal/config"
	"factorypool/internal/store"
)

const (
	sonnetAlias = "claude-sonnet-4-5"
	sonnetID    = "claude-sonnet-4-5-20250929"
	sonnetBody  = `{"model":"claude-sonnet-4-5"}`
)

func testModels() *ModelMap {
	return NewModelMap([]store.ModelRow{
		{Alias: sonnetAlias, Upstream: sonnetID, Listed: true},
		{Alias: "claude-opus-4-1", Upstream: "claude-opus-4-1-20250805", Listed: true},
		{Alias: "hidden", Upstream: "hidden-upstream"},
	})
}

func rewriteOK(t *testing.T, body string, h http.Header, up config.Upstream) Rewritten {
	t.Helper()
	got, err := Rewrite([]byte(body), h, testModels(), up)
	if err != nil {
		t.Fatalf("Rewrite returned an error: %v", err)
	}
	return got
}

func decodeJSON[T any](t *testing.T, body []byte) T {
	t.Helper()
	var value T
	if err := json.Unmarshal(body, &value); err != nil {
		t.Fatalf("cannot decode test JSON: %v", err)
	}
	return value
}

func TestRewriteAlias(t *testing.T) {
	got := rewriteOK(t, `{"model":"claude-sonnet-4-5","stream":true}`, nil, config.Upstream{})
	fields := decodeJSON[map[string]json.RawMessage](t, got.Body)
	if got.Model != sonnetAlias || got.UpstreamModel != sonnetID || !got.Stream || string(fields["model"]) != `"claude-sonnet-4-5-20250929"` {
		t.Fatal("alias did not resolve to the upstream ID with streaming enabled")
	}

	t.Run("alias takes precedence over identical upstream ID", func(t *testing.T) {
		rows := []store.ModelRow{{Alias: "other", Upstream: sonnetAlias}, {Alias: sonnetAlias, Upstream: sonnetID}}
		got, err := Rewrite([]byte(sonnetBody), nil, NewModelMap(rows), config.Upstream{})
		if err != nil || got.UpstreamModel != sonnetID {
			t.Fatal("exact alias did not take precedence over the upstream ID")
		}
	})
}

func TestRewriteUpstreamIDDirect(t *testing.T) {
	got := rewriteOK(t, `{"model":"claude-sonnet-4-5-20250929"}`, nil, config.Upstream{})
	fields := decodeJSON[map[string]json.RawMessage](t, got.Body)
	if got.Model != sonnetID || got.UpstreamModel != sonnetID || got.Stream || string(fields["model"]) != `"claude-sonnet-4-5-20250929"` {
		t.Fatal("direct upstream ID did not pass through with streaming disabled")
	}
}

func TestRewriteUnknownModel(t *testing.T) {
	mm := testModels()
	listed := mm.Listed()
	if !slices.Equal(listed, []string{sonnetAlias, "claude-opus-4-1"}) {
		t.Fatalf("Listed() = %v, want listed aliases in input order", listed)
	}
	listed[0] = "mutated"
	_, err := Rewrite([]byte(`{"model":"Claude-sonnet-4-5"}`), nil, mm, config.Upstream{})
	var reqErr *RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("error type = %T, want *RequestError", err)
	}
	if reqErr.Status != http.StatusBadRequest || reqErr.Type != "invalid_request_error" ||
		reqErr.Message != "未知模型 Claude-sonnet-4-5，可用：claude-sonnet-4-5, claude-opus-4-1" {
		t.Fatalf("unexpected model error: %+v", reqErr)
	}
}

func TestRewriteStripsUserIDKeepsOtherMetadata(t *testing.T) {
	got := rewriteOK(t, `{"model":"claude-sonnet-4-5","metadata":{"user_id":"member","foo": { "z": "<>&", "a": 1 }}}`, nil, config.Upstream{})
	fields := decodeJSON[map[string]json.RawMessage](t, got.Body)
	metadata := decodeJSON[map[string]json.RawMessage](t, fields["metadata"])
	if _, present := metadata["user_id"]; present {
		t.Fatal("metadata.user_id was forwarded")
	}
	if string(metadata["foo"]) != `{ "z": "<>&", "a": 1 }` {
		t.Fatal("metadata.foo was removed or changed")
	}
}

func TestRewriteDropsEmptyMetadata(t *testing.T) {
	got := rewriteOK(t, `{"model":"claude-sonnet-4-5","metadata":{"user_id":"member"}}`, nil, config.Upstream{})
	fields := decodeJSON[map[string]json.RawMessage](t, got.Body)
	if _, present := fields["metadata"]; present {
		t.Fatal("empty metadata was forwarded")
	}
}

func TestRewritePreservesBytes(t *testing.T) {
	body := `{
		"model": "claude-sonnet-4-5",
		"messages": [ { "role": "user", "content": [ {"type": "text", "text": "<hi>&\u0021", "cache_control": { "type": "ephemeral" } } ] } ],
		"tools": [ { "name": "tool", "input_schema": {"type": "object"}, "cache_control": {"ttl": "1h", "type": "ephemeral"} } ],
		"thinking": { "type": "enabled", "budget_tokens": 1e3, "cache_control": { "type": "ephemeral" } },
		"system": [ { "text": "example", "type": "text" } ],
		"metadata": { "foo": [1, 2] },
		"stream": true
	}`
	got := rewriteOK(t, body, nil, config.Upstream{})
	before := decodeJSON[map[string]json.RawMessage](t, []byte(body))
	after := decodeJSON[map[string]json.RawMessage](t, got.Body)
	for _, field := range []string{"messages", "tools", "thinking", "system", "metadata", "stream"} {
		if !bytes.Equal(after[field], before[field]) {
			t.Errorf("raw bytes of %s changed", field)
		}
	}
	if string(after["model"]) != `"claude-sonnet-4-5-20250929"` {
		t.Error("model was not rewritten while preserving the other fields")
	}
}

func TestSystemPrefixString(t *testing.T) {
	up := config.Upstream{SystemPrefix: "prefix <&>\n"}
	got := rewriteOK(t, `{"model":"claude-sonnet-4-5","system":"old\u0021"}`, nil, up)
	fields := decodeJSON[map[string]json.RawMessage](t, got.Body)
	blocks := decodeJSON[[]struct{ Type, Text string }](t, fields["system"])
	want := []struct{ Type, Text string }{{"text", "prefix <&>\n"}, {"text", "old!"}}
	if !slices.Equal(blocks, want) {
		t.Fatal("system does not contain the prefix and original text in order")
	}

	t.Run("omitted system", func(t *testing.T) {
		got := rewriteOK(t, sonnetBody, nil, up)
		fields := decodeJSON[map[string]json.RawMessage](t, got.Body)
		blocks := decodeJSON[[]struct{ Type, Text string }](t, fields["system"])
		if !slices.Equal(blocks, want[:1]) {
			t.Fatal("omitted system did not become a single prefix block")
		}
	})
}

func TestSystemPrefixArray(t *testing.T) {
	const original = `{ "text": "<old>&", "type": "text", "cache_control": { "type": "ephemeral" } }`
	const second = `{"type":"text", "text":"next"}`
	body := `{"model":"claude-sonnet-4-5","system":[ ` + original + `, ` + second + ` ]}`
	up := config.Upstream{SystemPrefix: "prefix"}
	got := rewriteOK(t, body, nil, up)
	fields := decodeJSON[map[string]json.RawMessage](t, got.Body)
	blocks := decodeJSON[[]json.RawMessage](t, fields["system"])
	if len(blocks) != 3 || string(blocks[1]) != original || string(blocks[2]) != second {
		t.Fatal("original system block bytes or order changed")
	}
	first := decodeJSON[struct{ Type, Text string }](t, blocks[0])
	if first.Type != "text" || first.Text != "prefix" {
		t.Fatal("first system block is not the configured text prefix")
	}

	t.Run("empty array", func(t *testing.T) {
		got := rewriteOK(t, `{"model":"claude-sonnet-4-5","system":[  ]}`, nil, up)
		fields := decodeJSON[map[string]json.RawMessage](t, got.Body)
		blocks := decodeJSON[[]struct{ Type, Text string }](t, fields["system"])
		if len(blocks) != 1 || blocks[0].Type != "text" || blocks[0].Text != "prefix" {
			t.Fatal("empty system array did not become a single prefix block")
		}
	})
}

func TestSessionID(t *testing.T) {
	const body = `{"model":"claude-sonnet-4-5","metadata":{"user_id":"user_local_account_acct_session_meta-id_1"}}`
	for _, tt := range []struct{ name, body, header, want string }{
		{"header before metadata", body, "header-id", "header-id"},
		{"metadata fallback", body, "", "meta-id_1"},
		{"no session marker", `{"model":"claude-sonnet-4-5","metadata":{"user_id":"member"}}`, "", ""},
		{"neither source", sonnetBody, "", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := make(http.Header)
			if tt.header != "" {
				h.Set("X-Claude-Code-Session-Id", tt.header)
			}
			got := rewriteOK(t, tt.body, h, config.Upstream{})
			if got.SessionID != tt.want {
				t.Fatal("SessionID did not come from the expected source")
			}
			fields := decodeJSON[map[string]json.RawMessage](t, got.Body)
			if _, present := fields["metadata"]; present {
				t.Fatal("metadata containing only user_id was forwarded")
			}
		})
	}
}

func TestBetaAllowlist(t *testing.T) {
	const allowed = "interleaved-thinking-2025-05-14"
	const other = "fine-grained-tool-streaming-2025-05-14"
	in := make(http.Header)
	in.Set("anthropic-beta", "a,interleaved-thinking-2025-05-14,b")
	up := config.Upstream{BetaAllowlist: []string{allowed}}
	if got := UpstreamHeaders(in, up, "test-access").Get("anthropic-beta"); got != allowed {
		t.Fatal("anthropic-beta did not retain exactly the allowed token")
	}
	in.Add("anthropic-beta", "  "+other+", c")
	up.BetaAllowlist = append(up.BetaAllowlist, other)
	if got := UpstreamHeaders(in, up, "test-access").Get("anthropic-beta"); got != allowed+","+other {
		t.Fatal("anthropic-beta did not filter all header lines in order")
	}
	if _, present := UpstreamHeaders(in, config.Upstream{}, "test-access")["Anthropic-Beta"]; present {
		t.Fatal("empty filtered anthropic-beta header was forwarded")
	}
}

func TestUpstreamHeadersDropClientCreds(t *testing.T) {
	in := make(http.Header)
	in.Set("Authorization", "Bearer test-member")
	in.Set("x-api-key", "test-member-key")
	in.Set("Cookie", "session=test-member")
	in.Set("X-Forwarded-For", "192.0.2.1")
	in.Set("X-Forwarded-Proto", "https")
	in.Set("X-Claude-Code-Session-Id", "test-client-session")
	in.Set("User-Agent", "test-client")
	in.Set("Content-Type", "text/plain")
	in.Add("Accept", "application/json")
	in.Add("Accept", "text/event-stream")

	got := UpstreamHeaders(in, config.Upstream{}, "test-account")
	if got.Get("Authorization") != "Bearer test-account" {
		t.Fatal("Authorization did not use the account token")
	}
	for _, name := range []string{"x-api-key", "Cookie", "X-Forwarded-For", "X-Forwarded-Proto", "X-Claude-Code-Session-Id", "User-Agent"} {
		if _, present := got[http.CanonicalHeaderKey(name)]; present {
			t.Errorf("client header %s was forwarded", name)
		}
	}
	if got.Get("anthropic-version") != "2023-06-01" || got.Get("Content-Type") != "application/json" ||
		!slices.Equal(got.Values("Accept"), []string{"application/json", "text/event-stream"}) {
		t.Fatal("outgoing version, content type, or Accept headers do not match the rules")
	}

	in.Set("anthropic-version", "test-client-version")
	up := config.Upstream{StaticHeaders: map[string]string{"user-agent": "test-configured", "X-Static": "test-configured-value"}}
	got = UpstreamHeaders(in, up, "test-account")
	if got.Get("anthropic-version") != "test-client-version" || got.Get("User-Agent") != "test-configured" || got.Get("X-Static") != "test-configured-value" {
		t.Fatal("client version or configured static headers were not applied")
	}
}
