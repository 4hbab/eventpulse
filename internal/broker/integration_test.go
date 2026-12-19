//go:build integration

package broker

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Integration tests need a running RabbitMQ (make rabbit) and
// EVENTPULSE_TEST_RABBITMQ_URL, e.g. amqp://guest:guest@localhost:5672/.
// Run with: make test-integration
func integrationClient(t *testing.T) (*Client, context.CancelFunc) {
	t.Helper()
	url := os.Getenv("EVENTPULSE_TEST_RABBITMQ_URL")
	if url == "" {
		t.Skip("EVENTPULSE_TEST_RABBITMQ_URL not set")
	}
	c := NewClient(ClientConfig{
		URL:     url,
		Address: "integration",
		Name:    "eventpulse-integration-test",
		Backoff: Backoff{Base: 10 * time.Millisecond, Max: 100 * time.Millisecond},
		Topology: TopologyConfig{
			Exchanges: []ExchangeConfig{{Name: "it.events", Kind: "topic"}},
			// Durable because RabbitMQ 4 rejects transient non-exclusive
			// queues; x-expires deletes it a minute after the tests stop.
			Queues:   []QueueConfig{{Name: "it.queue", Durable: true, Args: amqp.Table{"x-expires": int32(60_000)}}},
			Bindings: []BindingConfig{{QueueName: "it.queue", ExchangeName: "it.events", RoutingKey: "#"}},
		},
	}, slog.New(slog.NewTextHandler(t.Output(), nil)))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("Run did not stop")
		}
	})

	readyCtx, cancelReady := context.WithTimeout(ctx, 10*time.Second)
	defer cancelReady()
	if err := c.WaitReady(readyCtx); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}
	return c, cancel
}

func TestIntegrationPublishConfirmed(t *testing.T) {
	c, _ := integrationClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Publish(ctx, "it.events", "event.test", map[string]string{"k": "v"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
}

func TestIntegrationConcurrentPublishes(t *testing.T) {
	c, _ := integrationClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	const n = 50
	errs := make(chan error, n)
	for i := range n {
		go func() { errs <- c.Publish(ctx, "it.events", "event.test", i) }()
	}
	for range n {
		if err := <-errs; err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
}

// A channel-level exception (404 on a missing exchange) closes only the
// publisher channel. The whole session must be invalidated and rebuilt.
func TestIntegrationChannelFailureRebuildsSession(t *testing.T) {
	c, _ := integrationClient(t)
	gen := c.Generation()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Publish(ctx, "it.does-not-exist", "event.test", "x"); err == nil {
		t.Fatal("publish to missing exchange succeeded")
	}

	deadline := time.Now().Add(5 * time.Second)
	for c.Generation() == gen || !c.Ready() {
		if time.Now().After(deadline) {
			t.Fatalf("session not rebuilt: generation=%d state=%s", c.Generation(), c.State())
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := c.Publish(ctx, "it.events", "event.test", "after"); err != nil {
		t.Fatalf("publish after rebuild: %v", err)
	}
}

// A topology conflict fails initialization, so the client must never
// become ready with a partially built session.
func TestIntegrationTopologyFailureNeverReady(t *testing.T) {
	ok, _ := integrationClient(t) // declares it.events as a topic exchange

	c := NewClient(ClientConfig{
		URL:     ok.cfg.URL,
		Address: "integration",
		Backoff: Backoff{Base: 10 * time.Millisecond, Max: 50 * time.Millisecond},
		Topology: TopologyConfig{
			Exchanges: []ExchangeConfig{{Name: "it.events", Kind: "fanout"}}, // PRECONDITION_FAILED
		},
	}, slog.New(slog.NewTextHandler(t.Output(), nil)))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()

	waitCtx, cancelWait := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancelWait()
	if err := c.WaitReady(waitCtx); err == nil {
		t.Fatal("client became ready despite topology conflict")
	}
	if err := c.Publish(context.Background(), "it.events", "x", "y"); err != ErrNotReady {
		t.Fatalf("Publish = %v, want ErrNotReady", err)
	}

	cancel()
	<-done
}
