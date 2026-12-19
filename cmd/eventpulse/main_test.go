package main

import (
	"bytes"
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"
)

// syncBuffer is a goroutine-safe log sink.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

// closedPortURL returns an AMQP URL whose port refuses connections.
func closedPortURL(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	return "amqp://guest:guest@" + addr + "/"
}

// runAsync starts run and returns a function that waits for its result.
func runAsync(ctx context.Context, getenv func(string) string, out *syncBuffer) func(time.Duration) (error, bool) {
	done := make(chan error, 1)
	go func() { done <- run(ctx, getenv, out) }()
	return func(limit time.Duration) (error, bool) {
		select {
		case err := <-done:
			return err, true
		case <-time.After(limit):
			return nil, false
		}
	}
}

func TestRunRejectsInvalidConfig(t *testing.T) {
	defer goleak.VerifyNone(t)
	err := run(context.Background(), env(map[string]string{}), &syncBuffer{})
	if err == nil || !strings.Contains(err.Error(), "RABBITMQ_URL is required") {
		t.Fatalf("run = %v, want a configuration error", err)
	}
}

func TestRunFailsWhenBrokerNeverReady(t *testing.T) {
	defer goleak.VerifyNone(t)
	out := &syncBuffer{}
	wait := runAsync(context.Background(), env(map[string]string{
		"RABBITMQ_URL":    closedPortURL(t),
		"STARTUP_TIMEOUT": "200ms",
		"RECONNECT_BASE":  "10ms",
		"RECONNECT_MAX":   "50ms",
	}), out)

	err, finished := wait(5 * time.Second)
	if !finished {
		t.Fatal("run did not give up after STARTUP_TIMEOUT")
	}
	if err == nil || !strings.Contains(err.Error(), "STARTUP_TIMEOUT") {
		t.Fatalf("run = %v, want a startup timeout error", err)
	}
}

func TestRunInterruptedDuringStartupExitsCleanly(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctx, cancel := context.WithCancel(context.Background())
	wait := runAsync(ctx, env(map[string]string{
		"RABBITMQ_URL":    closedPortURL(t),
		"STARTUP_TIMEOUT": "1m",
		"RECONNECT_BASE":  "10ms",
		"RECONNECT_MAX":   "50ms",
	}), &syncBuffer{})

	time.Sleep(100 * time.Millisecond)
	cancel()
	err, finished := wait(5 * time.Second)
	if !finished {
		t.Fatal("run did not stop after cancellation during startup")
	}
	if err != nil {
		t.Fatalf("run = %v, want nil for an interrupted startup", err)
	}
}
