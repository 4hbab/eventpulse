//go:build integration

package broker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"testing"
	"time"
)

// Failure scenarios from the Phase 0 guide. The proxy-based tests run with
// every integration run; the restart test also needs
// EVENTPULSE_TEST_RABBITMQ_CONTAINER (make test-integration sets it).

func brokerHostPort(t *testing.T) string {
	t.Helper()
	u, err := url.Parse(integrationURL(t))
	if err != nil {
		t.Fatal(err)
	}
	host, port := u.Hostname(), u.Port()
	if port == "" {
		port = "5672"
	}
	if host == "localhost" {
		host = "127.0.0.1" // the proxy dials IPv4 explicitly
	}
	return host + ":" + port
}

func throughProxy(p *faultProxy, publishTimeout time.Duration) func(*ClientConfig) {
	return func(c *ClientConfig) {
		c.URL = p.proxiedURL(c.URL)
		c.PublishTimeout = publishTimeout
		c.CloseTimeout = 200 * time.Millisecond
		c.DialTimeout = time.Second
	}
}

func waitFor(t *testing.T, what string, limit time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", limit, what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Scenario: the network drops (or the broker crashes) under an established
// session. Readiness drops, a new generation is built, publishing resumes.
func TestIntegrationConnectionDropRecovers(t *testing.T) {
	proxy := newFaultProxy(t, brokerHostPort(t))
	c := integrationClient(t, throughProxy(proxy, 2*time.Second))
	gen := c.Generation()
	if err := c.Publish(context.Background(), msg(uniqueID(t, 0), itRouted)); err != nil {
		t.Fatalf("publish before drop: %v", err)
	}

	proxy.Sever()
	waitFor(t, "a new ready generation", 5*time.Second, func() bool {
		return c.Ready() && c.Generation() > gen
	})
	if err := c.Publish(context.Background(), msg(uniqueID(t, 1), itRouted)); err != nil {
		t.Fatalf("publish after recovery: %v", err)
	}
}

// Scenario: the broker stops answering but the connection stays open. A
// publish that was sent must end at its deadline as uncertain, never as
// not-sent and never by hanging.
func TestIntegrationHungBrokerPublishIsUncertain(t *testing.T) {
	proxy := newFaultProxy(t, brokerHostPort(t))
	c := integrationClient(t, throughProxy(proxy, 300*time.Millisecond))

	proxy.Freeze()
	start := time.Now()
	err := c.Publish(context.Background(), msg(uniqueID(t, 0), itRouted))
	elapsed := time.Since(start)
	proxy.Thaw()

	if !errors.Is(err, ErrPublishUncertain) {
		t.Fatalf("Publish = %v, want ErrPublishUncertain", err)
	}
	if errors.Is(err, ErrNotSent) {
		t.Fatalf("a sent publish was reported as not sent: %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("Publish took %s with a 300ms publish timeout", elapsed)
	}
}

// Scenario: the caller gives up while waiting for a confirmation. Publish
// returns promptly, as uncertain.
func TestIntegrationCancelWhileAwaitingConfirm(t *testing.T) {
	proxy := newFaultProxy(t, brokerHostPort(t))
	c := integrationClient(t, throughProxy(proxy, time.Minute))

	proxy.Freeze()
	defer proxy.Thaw()
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)

	start := time.Now()
	err := c.Publish(ctx, msg(uniqueID(t, 0), itRouted))
	if !errors.Is(err, ErrPublishUncertain) || !errors.Is(err, context.Canceled) {
		t.Fatalf("Publish = %v, want ErrPublishUncertain wrapping context.Canceled", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Publish took %s to notice cancellation", elapsed)
	}
}

// Scenario: shutdown while the broker is hung. Run must still return within
// its close timeout instead of waiting on the broker.
func TestIntegrationShutdownWithHungBroker(t *testing.T) {
	proxy := newFaultProxy(t, brokerHostPort(t))
	cfg := ClientConfig{
		URL:          proxy.proxiedURL(integrationURL(t)),
		Address:      "integration",
		Backoff:      Backoff{Base: 10 * time.Millisecond, Max: 100 * time.Millisecond},
		CloseTimeout: 200 * time.Millisecond,
	}
	c, err := NewClient(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	if err := c.WaitReady(context.Background()); err != nil {
		t.Fatal(err)
	}

	proxy.Freeze()
	defer proxy.Thaw()
	start := time.Now()
	cancel()
	select {
	case <-done:
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("Run took %s to stop with a 200ms close timeout", elapsed)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop while the broker was hung")
	}
}

// Scenario: RabbitMQ itself restarts. Readiness drops and publishes fail
// fast as not-sent during the outage; afterwards a new generation has
// redeclared the topology and publishing resumes, without restarting the
// client. it.events is a transient exchange, so it does not survive the
// restart: a routed publish afterwards proves the topology was redeclared.
func TestIntegrationZBrokerRestartRecovers(t *testing.T) {
	container := os.Getenv("EVENTPULSE_TEST_RABBITMQ_CONTAINER")
	if container == "" {
		if os.Getenv("CI") == "true" {
			// CI must prove restart recovery; a silent skip would hide it.
			t.Fatal("EVENTPULSE_TEST_RABBITMQ_CONTAINER must be set in CI")
		}
		t.Skip("EVENTPULSE_TEST_RABBITMQ_CONTAINER not set")
	}
	docker := func(args ...string) {
		t.Helper()
		if out, err := exec.Command("docker", args...).CombinedOutput(); err != nil {
			t.Fatalf("docker %v: %v\n%s", args, err, out)
		}
	}
	t.Cleanup(func() { exec.Command("docker", "start", container).Run() })

	c := integrationClient(t, func(cfg *ClientConfig) {
		cfg.Backoff = Backoff{Base: 100 * time.Millisecond, Max: time.Second}
	})
	gen := c.Generation()
	if err := c.Publish(context.Background(), msg(uniqueID(t, 0), itRouted)); err != nil {
		t.Fatalf("publish before restart: %v", err)
	}

	docker("stop", container)
	waitFor(t, "readiness to drop", 10*time.Second, func() bool { return !c.Ready() })

	start := time.Now()
	err := c.Publish(context.Background(), msg(uniqueID(t, 1), itRouted))
	if !errors.Is(err, ErrNotSent) {
		t.Fatalf("publish during outage = %v, want ErrNotSent", err)
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("publish during outage took %s; it should fail fast", elapsed)
	}

	docker("start", container)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	if err := c.WaitReady(ctx); err != nil {
		t.Fatalf("not ready after restart: %v", err)
	}
	if c.Generation() <= gen {
		t.Fatalf("generation %d after restart, want > %d", c.Generation(), gen)
	}
	if err := c.Publish(context.Background(), msg(uniqueID(t, 2), itRouted)); err != nil {
		t.Fatalf("publish after restart: %v", err)
	}
}

// Closing a session twice (e.g. once from a failure, once from shutdown)
// must be safe. The client then rebuilds the session it lost.
func TestIntegrationSessionCloseTwice(t *testing.T) {
	c := integrationClient(t)
	gen := c.Generation()
	s := c.readySession()
	if s == nil {
		t.Fatal("no ready session")
	}
	s.close(time.Second)
	s.close(time.Second)
	waitFor(t, "the closed session to be replaced", 5*time.Second, func() bool {
		return c.Ready() && c.Generation() > gen
	})
}
