package config

import (
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	got, err := Load(func(string) string { return "" })
	if err != nil {
		t.Fatalf("Load() with empty environment: %v", err)
	}
	want := Config{
		Listen:             "127.0.0.1:8080",
		DataDir:            "./data",
		BackupInterval:     15 * time.Minute,
		BackupKeep:         96,
		AccountConcurrency: 2,
		QueueWait:          30 * time.Second,
		QueueMax:           1000,
		MaxFailover:        2,
		BodyLimit:          33554432,
		FirstByteTimeout:   300 * time.Second,
		StreamIdleTimeout:  180 * time.Second,
		RefreshConcurrency: 8,
		RefreshRate:        5,
		RefreshLead:        30 * time.Minute,
		UsageRetention:     720 * time.Hour,
		StickyTTL:          time.Hour,
		StickyMax:          100000,
		ShutdownGrace:      30 * time.Second,
	}
	if got != want {
		t.Error("Load() with empty environment returned an unexpected default")
	}
}

func TestLoadRejectsZero(t *testing.T) {
	for _, name := range []string{
		"FP_BACKUP_KEEP", "FP_ACCOUNT_CONCURRENCY", "FP_QUEUE_MAX",
		"FP_MAX_FAILOVER", "FP_BODY_LIMIT", "FP_REFRESH_CONCURRENCY", "FP_STICKY_MAX",
		"FP_BACKUP_INTERVAL", "FP_QUEUE_WAIT", "FP_FIRST_BYTE_TIMEOUT",
		"FP_STREAM_IDLE_TIMEOUT", "FP_REFRESH_LEAD", "FP_USAGE_RETENTION",
		"FP_STICKY_TTL", "FP_SHUTDOWN_GRACE", "FP_REFRESH_RATE",
	} {
		for _, value := range []string{"0", "-1", "invalid", "1e999"} {
			t.Run(name+"/"+value, func(t *testing.T) {
				_, err := Load(func(key string) string {
					if key == name {
						return value
					}
					return ""
				})
				if err == nil {
					t.Error("Load() accepted an invalid numeric setting")
				}
			})
		}
	}
	for _, value := range []string{"-0", "NaN", "+Inf", "-Inf", "Infinity"} {
		t.Run("FP_REFRESH_RATE/"+value, func(t *testing.T) {
			_, err := Load(func(key string) string {
				if key == "FP_REFRESH_RATE" {
					return value
				}
				return ""
			})
			if err == nil {
				t.Error("Load() accepted a non-positive or non-finite refresh rate")
			}
		})
	}
}

func TestUpstreamValidate(t *testing.T) {
	upstream := DefaultUpstream()
	if err := upstream.Validate(); err != nil {
		t.Fatalf("default upstream failed validation: %v", err)
	}
	t.Run("empty messages URL", func(t *testing.T) {
		upstream := DefaultUpstream()
		upstream.MessagesURL = ""
		if err := upstream.Validate(); err == nil {
			t.Error("Validate() accepted an empty messages URL")
		}
	})
	for _, cooldown := range []string{"", "abc", "0s", "-1h"} {
		t.Run("quota cooldown="+cooldown, func(t *testing.T) {
			upstream := DefaultUpstream()
			upstream.QuotaCooldown = cooldown
			if err := upstream.Validate(); err == nil {
				t.Errorf("Validate() accepted quota cooldown %q", cooldown)
			}
		})
	}
	for _, name := range []string{"Authorization", "X-API-Key", "Host", "content-length"} {
		upstream.StaticHeaders = map[string]string{name: "test"}
		if err := upstream.Validate(); err == nil {
			t.Errorf("Validate() accepted static header %s", name)
		}
	}
	upstream.StaticHeaders = nil
	upstream.TokenFormat = "xml"
	if err := upstream.Validate(); err == nil {
		t.Error("Validate() accepted token format xml")
	}
	upstream.TokenFormat = "form"
	upstream.TokenURL = "http://example.test/token"
	if err := upstream.Validate(); err != nil {
		t.Errorf("Validate() rejected form and an absolute HTTP URL: %v", err)
	}
	upstream.TokenURL = "/token"
	if err := upstream.Validate(); err == nil {
		t.Error("Validate() accepted a relative token URL")
	}
}
