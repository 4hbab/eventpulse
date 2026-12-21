//go:build integration

package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Integration tests need a running RabbitMQ (make rabbit) and
// EVENTPULSE_TEST_RABBITMQ_URL, e.g. amqp://guest:guest@localhost:5672/.
// Run with: make test-integration

const (
	itExchange = "it.events"
	itQueue    = "it.queue"
	itRouted   = "event.test" // matches the it.queue binding
	itUnrouted = "unrouted.test"
)

func integrationURL(t *testing.T) string {
	t.Helper()
	url := os.Getenv("EVENTPULSE_TEST_RABBITMQ_URL")
	if url == "" {
		t.Skip("EVENTPULSE_TEST_RABBITMQ_URL not set")
	}
	return url
}

// integrationClient starts a running client on the test topology. Options
// can adjust the config before the client is created.
func integrationClient(t *testing.T, opts ...func(*ClientConfig)) *Client {
	t.Helper()
	cfg := ClientConfig{
		URL:     integrationURL(t),
		Address: "integration",
		Name:    "eventpulse-integration-test",
		Backoff: Backoff{Base: 10 * time.Millisecond, Max: 100 * time.Millisecond},
		Topology: TopologyConfig{
			Exchanges: []ExchangeConfig{{Name: itExchange, Kind: "topic"}},
			// Durable because RabbitMQ 4 rejects transient non-exclusive
			// queues; x-expires deletes it a minute after the tests stop.
			Queues:   []QueueConfig{{Name: itQueue, Durable: true, Args: amqp.Table{"x-expires": int32(60_000)}}},
			Bindings: []BindingConfig{{QueueName: itQueue, ExchangeName: itExchange, RoutingKey: "event.#"}},
		},
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	c, err := NewClient(cfg, slog.New(slog.NewTextHandler(t.Output(), nil)))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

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
	return c
}

// rawChannel opens a plain AMQP channel for inspecting the broker.
func rawChannel(t *testing.T) *amqp.Channel {
	t.Helper()
	conn, err := amqp.Dial(integrationURL(t))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("channel: %v", err)
	}
	return ch
}

func msg(id, routingKey string) Message {
	return Message{Exchange: itExchange, RoutingKey: routingKey, ID: id, Type: routingKey, Payload: map[string]string{"id": id}}
}

func uniqueID(t *testing.T, n int) string {
	return fmt.Sprintf("%s-%d-%d", t.Name(), time.Now().UnixNano(), n)
}

func TestIntegrationPublishSetsProperties(t *testing.T) {
	c := integrationClient(t)
	raw := rawChannel(t)
	if _, err := raw.QueuePurge(itQueue, false); err != nil {
		t.Fatalf("purge: %v", err)
	}

	m := msg(uniqueID(t, 0), itRouted)
	m.Schema = "test.schema.v1"
	before := time.Now().UTC().Truncate(time.Second)
	if err := c.Publish(context.Background(), m); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	d, ok, err := raw.Get(itQueue, true)
	if err != nil || !ok {
		t.Fatalf("Get: ok=%v err=%v", ok, err)
	}
	checks := []struct {
		name      string
		got, want any
	}{
		{"MessageId", d.MessageId, m.ID},
		{"Type", d.Type, m.Type},
		{"AppId", d.AppId, "eventpulse-integration-test"},
		{"ContentType", d.ContentType, "application/json"},
		{"DeliveryMode", d.DeliveryMode, amqp.Persistent},
		{"schema header", d.Headers["schema"], "test.schema.v1"},
	}
	for _, ch := range checks {
		if ch.got != ch.want {
			t.Errorf("%s = %v, want %v", ch.name, ch.got, ch.want)
		}
	}
	if d.Timestamp.Before(before) {
		t.Errorf("Timestamp %v is before the publish (%v)", d.Timestamp, before)
	}
}

func TestIntegrationConcurrentPublishes(t *testing.T) {
	c := integrationClient(t)
	const n = 50
	errs := make(chan error, n)
	for i := range n {
		go func() { errs <- c.Publish(context.Background(), msg(uniqueID(t, i), itRouted)) }()
	}
	for range n {
		if err := <-errs; err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
}

func TestIntegrationUnroutableIsReturned(t *testing.T) {
	c := integrationClient(t)
	m := msg(uniqueID(t, 0), itUnrouted)
	err := c.Publish(context.Background(), m)
	if !errors.Is(err, ErrPublishReturned) {
		t.Fatalf("Publish = %v, want ErrPublishReturned", err)
	}
	var pe *PublishError
	if !errors.As(err, &pe) || pe.MessageID != m.ID {
		t.Fatalf("error does not identify the message: %v", err)
	}
}

// Routing is reported per message, never attributed to a neighbor. This
// guards the ordering that Publish relies on: basic.return reaches the
// returns channel before basic.ack resolves the confirmation.
func TestIntegrationReturnCorrelation(t *testing.T) {
	c := integrationClient(t)
	for i := range 300 {
		routingKey := itRouted
		if i%3 == 0 {
			routingKey = itUnrouted
		}
		err := c.Publish(context.Background(), msg(uniqueID(t, i), routingKey))
		switch {
		case routingKey == itRouted && err != nil:
			t.Fatalf("publish %d (routed): %v", i, err)
		case routingKey == itUnrouted && !errors.Is(err, ErrPublishReturned):
			t.Fatalf("publish %d (unroutable): %v, want ErrPublishReturned", i, err)
		}
	}
}

// A channel-level exception (404 on a missing exchange) closes only the
// publisher channel. The outcome is uncertain from the client's point of
// view, and the whole session must be invalidated and rebuilt.
func TestIntegrationChannelFailureRebuildsSession(t *testing.T) {
	c := integrationClient(t)
	gen := c.Generation()

	bad := msg(uniqueID(t, 0), itRouted)
	bad.Exchange = "it.does-not-exist"
	if err := c.Publish(context.Background(), bad); !errors.Is(err, ErrPublishUncertain) {
		t.Fatalf("publish to missing exchange = %v, want ErrPublishUncertain", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for c.Generation() == gen || !c.Ready() {
		if time.Now().After(deadline) {
			t.Fatalf("session not rebuilt: generation=%d state=%s", c.Generation(), c.State())
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := c.Publish(context.Background(), msg(uniqueID(t, 1), itRouted)); err != nil {
		t.Fatalf("publish after rebuild: %v", err)
	}
}

// A topology conflict fails initialization, so the client must never
// become ready with a partially built session.
func TestIntegrationTopologyFailureNeverReady(t *testing.T) {
	integrationClient(t) // declares it.events as a topic exchange

	c, err := NewClient(ClientConfig{
		URL:     integrationURL(t),
		Address: "integration",
		Backoff: Backoff{Base: 10 * time.Millisecond, Max: 50 * time.Millisecond},
		Topology: TopologyConfig{
			Exchanges: []ExchangeConfig{{Name: itExchange, Kind: "fanout"}}, // PRECONDITION_FAILED
		},
	}, slog.New(slog.NewTextHandler(t.Output(), nil)))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()

	waitCtx, cancelWait := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancelWait()
	if err := c.WaitReady(waitCtx); err == nil {
		t.Fatal("client became ready despite topology conflict")
	}
	if err := c.Publish(context.Background(), msg(uniqueID(t, 0), itRouted)); !errors.Is(err, ErrNotReady) {
		t.Fatalf("Publish = %v, want ErrNotReady", err)
	}

	cancel()
	<-done
}

// Declaring the same topology twice is a no-op, and a property conflict
// produces an error that explains what to do about it.
func TestIntegrationTopologyRedeclareAndConflict(t *testing.T) {
	topo := TopologyConfig{
		Exchanges: []ExchangeConfig{{Name: "it.topo.ex", Kind: amqp.ExchangeDirect, Durable: true}},
		Queues:    []QueueConfig{{Name: "it.topo.q", Durable: true, Args: amqp.Table{amqp.QueueTypeArg: "quorum"}}},
		Bindings:  []BindingConfig{{QueueName: "it.topo.q", ExchangeName: "it.topo.ex", RoutingKey: "k"}},
	}
	logger := slog.New(slog.NewTextHandler(t.Output(), nil))
	ch := rawChannel(t)
	t.Cleanup(func() {
		if err := TeardownTopology(rawChannel(t), topo, logger); err != nil {
			t.Errorf("TeardownTopology: %v", err)
		}
	})

	for i := range 2 {
		if err := SetupTopology(ch, topo, logger); err != nil {
			t.Fatalf("SetupTopology #%d: %v", i+1, err)
		}
	}

	conflict := topo
	conflict.Queues = []QueueConfig{{Name: "it.topo.q", Durable: true}} // classic, not quorum
	err := SetupTopology(ch, conflict, logger)
	if err == nil {
		t.Fatal("conflicting redeclaration succeeded")
	}
	var amqpErr *amqp.Error
	if !errors.As(err, &amqpErr) || amqpErr.Code != amqp.PreconditionFailed {
		t.Fatalf("error = %v, want PRECONDITION_FAILED", err)
	}
	if !strings.Contains(err.Error(), "different properties") {
		t.Fatalf("error lacks the explanation: %v", err)
	}
}
