package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func validEnv() map[string]string {
	return map[string]string{EnvRabbitMQURL: "amqp://guest:s3cret@localhost:5672/"}
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load(env(validEnv()))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := Config{
		RabbitMQURL:       "amqp://guest:s3cret@localhost:5672/",
		BrokerAddress:     "amqp://guest@localhost:5672/",
		LogLevel:          slog.LevelInfo,
		StartupTimeout:    DefaultStartupTimeout,
		PublishTimeout:    DefaultPublishTimeout,
		ShutdownTimeout:   DefaultShutdownTimeout,
		ReconnectBase:     DefaultReconnectBase,
		ReconnectMax:      DefaultReconnectMax,
		RabbitMQHeartbeat: DefaultRabbitMQHeartbeat,
		GeneratorRate:     DefaultGeneratorRate,
	}
	if cfg != want {
		t.Errorf("got %+v\nwant %+v", cfg, want)
	}
}

func TestLoadOverrides(t *testing.T) {
	m := validEnv()
	m[EnvLogLevel] = "DEBUG"
	m[EnvPublishTimeout] = "2s"
	m[EnvReconnectBase] = "1s"
	m[EnvReconnectMax] = "1m"
	m[EnvGeneratorRate] = "50"

	cfg, err := Load(env(m))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.LogLevel != slog.LevelDebug || cfg.PublishTimeout != 2*time.Second ||
		cfg.ReconnectBase != time.Second || cfg.ReconnectMax != time.Minute || cfg.GeneratorRate != 50 {
		t.Errorf("overrides not applied: %+v", cfg)
	}
}

func TestLoadRejects(t *testing.T) {
	tests := []struct {
		name    string
		set     map[string]string
		wantErr string
	}{
		{"missing url", map[string]string{EnvRabbitMQURL: ""}, "RABBITMQ_URL is required"},
		{"bad scheme", map[string]string{EnvRabbitMQURL: "http://localhost"}, "not a valid AMQP URI"},
		{"bad log level", map[string]string{EnvLogLevel: "verbose"}, "LOG_LEVEL"},
		{"unparseable duration", map[string]string{EnvPublishTimeout: "5"}, "PUBLISH_TIMEOUT"},
		{"zero duration", map[string]string{EnvStartupTimeout: "0s"}, "STARTUP_TIMEOUT must be positive"},
		{"negative duration", map[string]string{EnvRabbitMQHeartbeat: "-1s"}, "RABBITMQ_HEARTBEAT must be positive"},
		{"sub-second heartbeat", map[string]string{EnvRabbitMQHeartbeat: "500ms"}, "whole number of seconds"},
		{"fractional heartbeat", map[string]string{EnvRabbitMQHeartbeat: "1500ms"}, "whole number of seconds"},
		{"base above max", map[string]string{EnvReconnectBase: "1m", EnvReconnectMax: "1s"}, "must not exceed"},
		{"shutdown below publish", map[string]string{EnvShutdownTimeout: "1s", EnvPublishTimeout: "5s"}, "SHUTDOWN_TIMEOUT"},
		{"rate not int", map[string]string{EnvGeneratorRate: "fast"}, "not an integer"},
		{"rate zero", map[string]string{EnvGeneratorRate: "0"}, "GENERATOR_RATE must be between"},
		{"rate too high", map[string]string{EnvGeneratorRate: "2000000000"}, "GENERATOR_RATE must be between"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := validEnv()
			for k, v := range tt.set {
				m[k] = v
			}
			_, err := Load(env(m))
			if err == nil {
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("error %q does not mention %q", err, tt.wantErr)
			}
		})
	}
}

func TestLoadReportsAllErrors(t *testing.T) {
	_, err := Load(env(map[string]string{EnvLogLevel: "nope", EnvGeneratorRate: "-1"}))
	if err == nil {
		t.Fatal("expected error")
	}
	for _, want := range []string{EnvRabbitMQURL, EnvLogLevel, EnvGeneratorRate} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s", err, want)
		}
	}
}

func TestErrorsNeverContainPassword(t *testing.T) {
	m := validEnv()
	m[EnvRabbitMQURL] = "amqp://guest:s3cret@localhost:notaport/"
	_, err := Load(env(m))
	if err == nil {
		t.Fatal("expected error")
	}
	if strings.Contains(err.Error(), "s3cret") {
		t.Errorf("error leaks password: %q", err)
	}
}

func TestBrokerAddressRedaction(t *testing.T) {
	tests := map[string]string{
		"amqp://guest:s3cret@localhost:5672/":     "amqp://guest@localhost:5672/",
		"amqps://user:pw@rabbit.internal/prod":    "amqps://user@rabbit.internal:5671/prod",
		"amqp://localhost":                        "amqp://guest@localhost:5672/",
		"amqp://u:p@[::1]:5673/%2Fvh?heartbeat=5": "amqp://u@[::1]:5673/vh",
	}
	for in, want := range tests {
		m := validEnv()
		m[EnvRabbitMQURL] = in
		cfg, err := Load(env(m))
		if err != nil {
			t.Fatalf("%s: %v", in, err)
		}
		if cfg.BrokerAddress != want {
			t.Errorf("%s: got %q want %q", in, cfg.BrokerAddress, want)
		}
		if strings.Contains(cfg.BrokerAddress, "s3cret") || strings.Contains(cfg.BrokerAddress, ":pw@") {
			t.Errorf("%s: address leaks password: %q", in, cfg.BrokerAddress)
		}
	}
}
