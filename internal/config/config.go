package config

import (
	"encoding/base64"
	"fmt"
	"math"
	"strconv"
	"time"
)

type Config struct {
	Listen             string
	DataDir            string
	BackupDir          string
	BackupInterval     time.Duration
	BackupKeep         int
	AccountConcurrency int
	QueueWait          time.Duration
	QueueMax           int
	MaxFailover        int
	BodyLimit          int64
	FirstByteTimeout   time.Duration
	StreamIdleTimeout  time.Duration
	RefreshConcurrency int
	RefreshRate        float64
	RefreshLead        time.Duration
	UsageRetention     time.Duration
	StickyTTL          time.Duration
	StickyMax          int
	ShutdownGrace      time.Duration
	MasterKeyB64       string
	AdminToken         string
}

func Load(getenv func(string) string) (Config, error) {
	value := func(name, fallback string) string {
		if env := getenv(name); env != "" {
			return env
		}
		return fallback
	}

	var err error
	invalid := func(name, requirement string) {
		if err == nil {
			err = fmt.Errorf("%s must be %s", name, requirement)
		}
	}
	positiveInt := func(name, fallback string) int {
		n, parseErr := strconv.Atoi(value(name, fallback))
		if parseErr != nil || n <= 0 {
			invalid(name, "a positive integer")
		}
		return n
	}
	positiveDuration := func(name, fallback string) time.Duration {
		d, parseErr := time.ParseDuration(value(name, fallback))
		if parseErr != nil || d <= 0 {
			invalid(name, "a positive duration")
		}
		return d
	}

	bodyLimit, parseErr := strconv.ParseInt(value("FP_BODY_LIMIT", "33554432"), 10, 64)
	if parseErr != nil || bodyLimit <= 0 {
		invalid("FP_BODY_LIMIT", "a positive integer")
	}
	refreshRate, parseErr := strconv.ParseFloat(value("FP_REFRESH_RATE", "5"), 64)
	if parseErr != nil || refreshRate <= 0 || math.IsNaN(refreshRate) || math.IsInf(refreshRate, 0) {
		invalid("FP_REFRESH_RATE", "a finite positive number")
	}
	masterKey := getenv("FP_MASTER_KEY")
	if masterKey != "" {
		decoded, decodeErr := base64.StdEncoding.DecodeString(masterKey)
		if decodeErr != nil || len(decoded) != 32 {
			invalid("FP_MASTER_KEY", "a base64-encoded 32-byte key")
		}
	}

	cfg := Config{
		Listen:             value("FP_LISTEN", "127.0.0.1:8080"),
		DataDir:            value("FP_DATA_DIR", "./data"),
		BackupDir:          getenv("FP_BACKUP_DIR"),
		BackupInterval:     positiveDuration("FP_BACKUP_INTERVAL", "15m"),
		BackupKeep:         positiveInt("FP_BACKUP_KEEP", "96"),
		AccountConcurrency: positiveInt("FP_ACCOUNT_CONCURRENCY", "2"),
		QueueWait:          positiveDuration("FP_QUEUE_WAIT", "30s"),
		QueueMax:           positiveInt("FP_QUEUE_MAX", "1000"),
		MaxFailover:        positiveInt("FP_MAX_FAILOVER", "2"),
		BodyLimit:          bodyLimit,
		FirstByteTimeout:   positiveDuration("FP_FIRST_BYTE_TIMEOUT", "300s"),
		StreamIdleTimeout:  positiveDuration("FP_STREAM_IDLE_TIMEOUT", "180s"),
		RefreshConcurrency: positiveInt("FP_REFRESH_CONCURRENCY", "8"),
		RefreshRate:        refreshRate,
		RefreshLead:        positiveDuration("FP_REFRESH_LEAD", "30m"),
		UsageRetention:     positiveDuration("FP_USAGE_RETENTION", "720h"),
		StickyTTL:          positiveDuration("FP_STICKY_TTL", "1h"),
		StickyMax:          positiveInt("FP_STICKY_MAX", "100000"),
		ShutdownGrace:      positiveDuration("FP_SHUTDOWN_GRACE", "30s"),
		MasterKeyB64:       masterKey,
		AdminToken:         getenv("FP_ADMIN_TOKEN"),
	}
	if err != nil {
		return Config{}, err
	}
	return cfg, nil
}
