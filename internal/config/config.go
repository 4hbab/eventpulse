// Package config loads and validates EventPulse's runtime configuration.
//
// All environment parsing happens here so that the rest of the application
// receives a Config that is already known to be valid.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Config is the validated runtime configuration.
type Config struct {
	// RabbitMQURL contains credentials. Never log it; use BrokerAddress.
	RabbitMQURL string
	// BrokerAddress is RabbitMQURL with the password removed, safe for logs.
	BrokerAddress string

	LogLevel          slog.Level
	StartupTimeout    time.Duration
	PublishTimeout    time.Duration
	ShutdownTimeout   time.Duration
	ReconnectBase     time.Duration
	ReconnectMax      time.Duration
	RabbitMQHeartbeat time.Duration
	GeneratorRate     int
}

// Environment variable names.
const (
	EnvRabbitMQURL       = "RABBITMQ_URL"
	EnvLogLevel          = "LOG_LEVEL"
	EnvStartupTimeout    = "STARTUP_TIMEOUT"
	EnvPublishTimeout    = "PUBLISH_TIMEOUT"
	EnvShutdownTimeout   = "SHUTDOWN_TIMEOUT"
	EnvReconnectBase     = "RECONNECT_BASE"
	EnvReconnectMax      = "RECONNECT_MAX"
	EnvRabbitMQHeartbeat = "RABBITMQ_HEARTBEAT"
	EnvGeneratorRate     = "GENERATOR_RATE"
)

// Development defaults for non-secret settings. There is deliberately no
// default for RABBITMQ_URL: it carries credentials.
const (
	DefaultStartupTimeout    = 30 * time.Second
	DefaultPublishTimeout    = 5 * time.Second
	DefaultShutdownTimeout   = 15 * time.Second
	DefaultReconnectBase     = 500 * time.Millisecond
	DefaultReconnectMax      = 30 * time.Second
	DefaultRabbitMQHeartbeat = 10 * time.Second
	DefaultGeneratorRate     = 5
)

// maxGeneratorRate keeps time.Second/rate above zero, which time.NewTicker requires.
const maxGeneratorRate = int(time.Second)

// Load reads configuration through getenv (os.Getenv in production) and
// validates it. Every problem found is reported, not just the first.
func Load(getenv func(string) string) (Config, error) {
	var errs []error
	cfg := Config{RabbitMQURL: strings.TrimSpace(getenv(EnvRabbitMQURL))}

	if cfg.RabbitMQURL == "" {
		errs = append(errs, fmt.Errorf("%s is required", EnvRabbitMQURL))
	} else if uri, err := amqp.ParseURI(cfg.RabbitMQURL); err != nil {
		// The parse error can echo the input, so don't wrap it.
		errs = append(errs, fmt.Errorf("%s is not a valid AMQP URI", EnvRabbitMQURL))
	} else {
		cfg.BrokerAddress = redact(uri)
	}

	level, err := parseLogLevel(getenv(EnvLogLevel))
	if err != nil {
		errs = append(errs, err)
	}
	cfg.LogLevel = level

	durations := []struct {
		name string
		def  time.Duration
		dst  *time.Duration
	}{
		{EnvStartupTimeout, DefaultStartupTimeout, &cfg.StartupTimeout},
		{EnvPublishTimeout, DefaultPublishTimeout, &cfg.PublishTimeout},
		{EnvShutdownTimeout, DefaultShutdownTimeout, &cfg.ShutdownTimeout},
		{EnvReconnectBase, DefaultReconnectBase, &cfg.ReconnectBase},
		{EnvReconnectMax, DefaultReconnectMax, &cfg.ReconnectMax},
		{EnvRabbitMQHeartbeat, DefaultRabbitMQHeartbeat, &cfg.RabbitMQHeartbeat},
	}
	durationsOK := true
	for _, d := range durations {
		v, err := parsePositiveDuration(d.name, getenv(d.name), d.def)
		if err != nil {
			errs = append(errs, err)
			durationsOK = false
		}
		*d.dst = v
	}

	if durationsOK {
		if cfg.ReconnectBase > cfg.ReconnectMax {
			errs = append(errs, fmt.Errorf("%s (%s) must not exceed %s (%s)",
				EnvReconnectBase, cfg.ReconnectBase, EnvReconnectMax, cfg.ReconnectMax))
		}
		// AMQP negotiates heartbeats in whole seconds, and amqp091-go treats
		// anything that truncates to 0 as "use the server's value" (60s).
		if cfg.RabbitMQHeartbeat < time.Second || cfg.RabbitMQHeartbeat%time.Second != 0 {
			errs = append(errs, fmt.Errorf("%s must be a whole number of seconds of at least 1s, got %s",
				EnvRabbitMQHeartbeat, cfg.RabbitMQHeartbeat))
		}
		if cfg.ShutdownTimeout < cfg.PublishTimeout {
			errs = append(errs, fmt.Errorf("%s (%s) must be at least %s (%s) so in-flight publishes can finish",
				EnvShutdownTimeout, cfg.ShutdownTimeout, EnvPublishTimeout, cfg.PublishTimeout))
		}
	}

	rate, err := parseRate(getenv(EnvGeneratorRate))
	if err != nil {
		errs = append(errs, err)
	}
	cfg.GeneratorRate = rate

	if err := errors.Join(errs...); err != nil {
		return Config{}, fmt.Errorf("invalid configuration: %w", err)
	}
	return cfg, nil
}

// redact renders the broker address without the password.
func redact(uri amqp.URI) string {
	user := ""
	if uri.Username != "" {
		user = uri.Username + "@"
	}
	host := net.JoinHostPort(uri.Host, strconv.Itoa(uri.Port))
	return fmt.Sprintf("%s://%s%s/%s", uri.Scheme, user, host, strings.TrimPrefix(uri.Vhost, "/"))
}

func parseLogLevel(s string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("%s %q is not one of debug, info, warn, error", EnvLogLevel, s)
	}
}

func parsePositiveDuration(name, s string, def time.Duration) (time.Duration, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return def, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("%s %q is not a duration (e.g. 500ms, 5s, 1m)", name, s)
	}
	if d <= 0 {
		return 0, fmt.Errorf("%s must be positive, got %s", name, d)
	}
	return d, nil
}

func parseRate(s string) (int, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return DefaultGeneratorRate, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return 0, fmt.Errorf("%s %q is not an integer", EnvGeneratorRate, s)
	}
	if n <= 0 || n > maxGeneratorRate {
		return 0, fmt.Errorf("%s must be between 1 and %d, got %d", EnvGeneratorRate, maxGeneratorRate, n)
	}
	return n, nil
}
