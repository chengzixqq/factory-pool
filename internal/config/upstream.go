package config

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

type Upstream struct {
	MessagesURL    string            `json:"messages_url"`
	CountTokensURL string            `json:"count_tokens_url"`
	ModelsURL      string            `json:"models_url"`
	TokenURL       string            `json:"token_url"`
	ClientID       string            `json:"client_id"`
	TokenFormat    string            `json:"token_format"`
	DeviceAuthURL  string            `json:"device_auth_url"`
	StaticHeaders  map[string]string `json:"static_headers"`
	SystemPrefix   string            `json:"system_prefix"`
	BetaAllowlist  []string          `json:"beta_allowlist"`
	QuotaPatterns  []string          `json:"quota_patterns"`
	QuotaCooldown  string            `json:"quota_cooldown"`
}

func DefaultUpstream() Upstream {
	return Upstream{
		MessagesURL:   "https://api.factory.ai/api/llm/a/v1/messages",
		TokenFormat:   "json",
		BetaAllowlist: []string{"interleaved-thinking-2025-05-14", "fine-grained-tool-streaming-2025-05-14"},
		QuotaPatterns: []string{"quota", "usage limit", "insufficient credit"},
		QuotaCooldown: "1h",
	}
}

func (u Upstream) Validate() error {
	if u.MessagesURL == "" {
		return errors.New("messages_url must be an absolute HTTP or HTTPS URL")
	}
	for _, field := range []struct{ name, value string }{
		{"messages_url", u.MessagesURL},
		{"count_tokens_url", u.CountTokensURL},
		{"models_url", u.ModelsURL},
		{"token_url", u.TokenURL},
		{"device_auth_url", u.DeviceAuthURL},
	} {
		if field.value == "" {
			continue
		}
		parsed, err := url.Parse(field.value)
		if err != nil || parsed.Hostname() == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
			return fmt.Errorf("%s must be an absolute HTTP or HTTPS URL", field.name)
		}
	}
	if u.TokenFormat != "json" && u.TokenFormat != "form" {
		return errors.New("token_format must be json or form")
	}
	for name := range u.StaticHeaders {
		switch lower := strings.ToLower(name); lower {
		case "authorization", "x-api-key", "host", "content-length":
			return fmt.Errorf("static_headers must not contain %s", lower)
		}
	}
	if cooldown, err := time.ParseDuration(u.QuotaCooldown); err != nil || cooldown <= 0 {
		return errors.New("quota_cooldown must be a positive duration")
	}
	return nil
}
