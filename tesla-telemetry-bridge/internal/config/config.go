package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds runtime configuration loaded from environment variables.
type Config struct {
	ZMQEndpoint         string
	ZMQTopic            string
	ZMQReconnectMin     time.Duration
	ZMQReconnectMax     time.Duration
	ListenAddr          string
	AuthToken           string
	WSConnectionTimeout int
	WSHeartbeatInterval time.Duration
	MinEmitInterval     time.Duration
	InvertPackCurrent   bool
	StateFile           string
	SleepGracePeriod    time.Duration
	SeedVINs            []string
	LogLevel            slog.Level
}

// Load reads configuration from environment variables with sensible defaults.
func Load() (Config, error) {
	cfg := Config{
		ZMQEndpoint:         getEnv("ZMQ_ENDPOINT", "tcp://digi-ocean:5555"),
		ZMQTopic:            getEnv("ZMQ_TOPIC", ""),
		ZMQReconnectMin:     2 * time.Second,
		ZMQReconnectMax:     30 * time.Second,
		ListenAddr:          getEnv("LISTEN_ADDR", ":4460"),
		AuthToken:           os.Getenv("AUTH_TOKEN"),
		WSConnectionTimeout: 30,
		WSHeartbeatInterval: 15 * time.Second,
		MinEmitInterval:     0,
		InvertPackCurrent:   false,
		StateFile:           os.Getenv("STATE_FILE"),
		SleepGracePeriod:    90 * time.Second,
		LogLevel:            slog.LevelInfo,
	}

	var err error
	if v := os.Getenv("ZMQ_RECONNECT_MIN"); v != "" {
		if cfg.ZMQReconnectMin, err = time.ParseDuration(v); err != nil {
			return cfg, fmt.Errorf("invalid ZMQ_RECONNECT_MIN %q: %w", v, err)
		}
	}
	if v := os.Getenv("ZMQ_RECONNECT_MAX"); v != "" {
		if cfg.ZMQReconnectMax, err = time.ParseDuration(v); err != nil {
			return cfg, fmt.Errorf("invalid ZMQ_RECONNECT_MAX %q: %w", v, err)
		}
	}
	if v := os.Getenv("WS_CONNECTION_TIMEOUT"); v != "" {
		if cfg.WSConnectionTimeout, err = strconv.Atoi(v); err != nil || cfg.WSConnectionTimeout <= 0 {
			return cfg, fmt.Errorf("invalid WS_CONNECTION_TIMEOUT %q: must be positive integer", v)
		}
	}
	if v := os.Getenv("WS_HEARTBEAT_INTERVAL"); v != "" {
		if cfg.WSHeartbeatInterval, err = time.ParseDuration(v); err != nil {
			return cfg, fmt.Errorf("invalid WS_HEARTBEAT_INTERVAL %q: %w", v, err)
		}
	}
	if v := os.Getenv("MIN_EMIT_INTERVAL"); v != "" {
		if cfg.MinEmitInterval, err = time.ParseDuration(v); err != nil {
			return cfg, fmt.Errorf("invalid MIN_EMIT_INTERVAL %q: %w", v, err)
		}
	}
	if v := os.Getenv("INVERT_PACK_CURRENT"); v != "" {
		if cfg.InvertPackCurrent, err = strconv.ParseBool(v); err != nil {
			return cfg, fmt.Errorf("invalid INVERT_PACK_CURRENT %q: %w", v, err)
		}
	}
	if v := os.Getenv("SLEEP_GRACE_PERIOD"); v != "" {
		if cfg.SleepGracePeriod, err = time.ParseDuration(v); err != nil {
			return cfg, fmt.Errorf("invalid SLEEP_GRACE_PERIOD %q: %w", v, err)
		}
	}
	if v := os.Getenv("SEED_VINS"); v != "" {
		for _, part := range strings.Split(v, ",") {
			if vin := strings.ToUpper(strings.TrimSpace(part)); vin != "" {
				cfg.SeedVINs = append(cfg.SeedVINs, vin)
			}
		}
	}
	if v := os.Getenv("LOG_LEVEL"); v != "" {
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "debug":
			cfg.LogLevel = slog.LevelDebug
		case "info":
			cfg.LogLevel = slog.LevelInfo
		case "warn", "warning":
			cfg.LogLevel = slog.LevelWarn
		case "error":
			cfg.LogLevel = slog.LevelError
		default:
			return cfg, fmt.Errorf("invalid LOG_LEVEL %q: expected debug, info, warn, or error", v)
		}
	}

	if cfg.ZMQEndpoint == "" {
		return cfg, fmt.Errorf("ZMQ_ENDPOINT must not be empty")
	}
	if cfg.ZMQReconnectMin <= 0 {
		cfg.ZMQReconnectMin = 2 * time.Second
	}
	if cfg.ZMQReconnectMax < cfg.ZMQReconnectMin {
		cfg.ZMQReconnectMax = cfg.ZMQReconnectMin
	}

	return cfg, nil
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return fallback
}
