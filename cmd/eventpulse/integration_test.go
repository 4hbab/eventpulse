//go:build integration

package main

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"
)

// The full lifecycle against a real broker: start, publish, shut down in
// order, and leave no goroutine behind.
func TestIntegrationRunGracefulShutdown(t *testing.T) {
	url := os.Getenv("EVENTPULSE_TEST_RABBITMQ_URL")
	if url == "" {
		t.Skip("EVENTPULSE_TEST_RABBITMQ_URL not set")
	}
	defer goleak.VerifyNone(t)

	out := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	wait := runAsync(ctx, env(map[string]string{
		"RABBITMQ_URL":     url,
		"GENERATOR_RATE":   "200",
		"SHUTDOWN_TIMEOUT": "10s",
	}), out)

	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(out.String(), "EventPulse started") {
		if time.Now().After(deadline) {
			t.Fatalf("run never started:\n%s", out)
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(500 * time.Millisecond) // publish for a while, at 200/s
	cancel()

	err, finished := wait(15 * time.Second)
	if !finished {
		t.Fatalf("run did not return after cancellation:\n%s", out)
	}
	if err != nil {
		t.Fatalf("run = %v\n%s", err, out)
	}

	// "generator stopped" and "shutting down" race (both follow the same
	// cancellation); what matters is that the generator stops before the
	// broker connection closes, and that both finish before run returns.
	logs := out.String()
	before := func(a, b string) {
		t.Helper()
		i, j := strings.Index(logs, a), strings.Index(logs, b)
		if i < 0 || j < 0 || i > j {
			t.Fatalf("expected %q before %q:\n%s", a, b, logs)
		}
	}
	before("EventPulse started", "shutting down")
	before("generator stopped", "broker client closed")
	before("broker client closed", "shutdown complete")

	// Shutdown lets the in-flight publish finish instead of cancelling it.
	if strings.Contains(logs, "publish failed") {
		t.Fatalf("publishes failed during a clean run:\n%s", logs)
	}
}
