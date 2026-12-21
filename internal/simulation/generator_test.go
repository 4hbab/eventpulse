package simulation

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/4hbab/eventpulse/internal/broker"
	"github.com/4hbab/eventpulse/internal/event"
)

// fakePublisher records messages and returns scripted results in order,
// then nil.
type fakePublisher struct {
	mu       sync.Mutex
	messages []broker.Message
	results  []error
	// block, if set, makes Publish wait for a value before returning.
	block   chan struct{}
	ctxErrs []error // ctx.Err() observed when each Publish returned
}

func (f *fakePublisher) Publish(ctx context.Context, m broker.Message) error {
	if f.block != nil {
		<-f.block
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.messages = append(f.messages, m)
	f.ctxErrs = append(f.ctxErrs, ctx.Err())
	if len(f.results) == 0 {
		return nil
	}
	err := f.results[0]
	f.results = f.results[1:]
	return err
}

func (f *fakePublisher) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.messages)
}

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

func testConfig(pub Publisher) Config {
	n := 0
	return Config{
		Publisher:  pub,
		Exchange:   "events.topic",
		EventTypes: event.AllTypes(),
		Rate:       1000,
		Logger:     discard,
		Rand:       rand.New(rand.NewPCG(1, 2)),
		NewID:      func() string { n++; return fmt.Sprintf("id-%d", n) },
		Now:        func() time.Time { return time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("x", 3600)) },
	}
}

func TestNewGeneratorRejectsInvalidConfig(t *testing.T) {
	tests := map[string]func(*Config){
		"no publisher":   func(c *Config) { c.Publisher = nil },
		"no exchange":    func(c *Config) { c.Exchange = "" },
		"no event types": func(c *Config) { c.EventTypes = nil },
		"zero rate":      func(c *Config) { c.Rate = 0 },
		"negative rate":  func(c *Config) { c.Rate = -5 },
		"rate too high":  func(c *Config) { c.Rate = maxRate + 1 },
		"no logger":      func(c *Config) { c.Logger = nil },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			cfg := testConfig(&fakePublisher{})
			mutate(&cfg)
			if g, err := NewGenerator(cfg); err == nil || g != nil {
				t.Fatalf("NewGenerator accepted invalid config: %v", err)
			}
		})
	}
}

func TestGeneratedEventsAreDeterministic(t *testing.T) {
	events := func() []event.TrackingEvent {
		g, err := NewGenerator(testConfig(&fakePublisher{}))
		if err != nil {
			t.Fatal(err)
		}
		var out []event.TrackingEvent
		for range 20 {
			out = append(out, g.nextEvent())
		}
		return out
	}
	a, b := events(), events()
	if !reflect.DeepEqual(a, b) {
		t.Fatal("same seed produced different events")
	}
	for _, e := range a {
		if e.Timestamp.Location() != time.UTC {
			t.Fatalf("timestamp %v is not UTC", e.Timestamp)
		}
	}
}

func TestPublishedMessageCarriesEventIdentity(t *testing.T) {
	pub := &fakePublisher{}
	g, err := NewGenerator(testConfig(pub))
	if err != nil {
		t.Fatal(err)
	}
	g.publishOne(context.Background())

	m := pub.messages[0]
	evt, ok := m.Payload.(event.TrackingEvent)
	if !ok {
		t.Fatalf("payload is %T, want event.TrackingEvent", m.Payload)
	}
	if m.ID != evt.ID || m.ID != "id-1" {
		t.Errorf("message ID %q, event ID %q: want both id-1", m.ID, evt.ID)
	}
	if m.RoutingKey != string(evt.Type) || m.Type != string(evt.Type) {
		t.Errorf("routing key %q / type %q do not match event type %q", m.RoutingKey, m.Type, evt.Type)
	}
	if m.Schema != event.Schema || m.Exchange != "events.topic" {
		t.Errorf("schema %q exchange %q", m.Schema, m.Exchange)
	}
}

func TestStatsCountEveryOutcome(t *testing.T) {
	wrap := func(err error) error { return &broker.PublishError{MessageID: "x", Err: err} }
	pub := &fakePublisher{results: []error{
		nil,
		wrap(broker.ErrNotReady),
		wrap(broker.ErrBlocked),
		wrap(fmt.Errorf("%w: timed out", broker.ErrNotSent)),
		wrap(broker.ErrPublishUncertain),
		wrap(broker.ErrPublishNacked),
		wrap(broker.ErrPublishReturned),
		wrap(broker.ErrInvalidMessage),
		errors.New("something else"),
	}}
	g, err := NewGenerator(testConfig(pub))
	if err != nil {
		t.Fatal(err)
	}
	for range 9 {
		g.publishOne(context.Background())
	}

	want := Stats{Published: 1, NotSent: 3, Uncertain: 1, Nacked: 1, Returned: 1, Invalid: 1, Unexpected: 1}
	if got := g.Stats(); got != want {
		t.Fatalf("Stats = %v, want %v", got, want)
	}
	if got := g.Stats().Failed(); got != 8 {
		t.Fatalf("Failed = %d, want 8", got)
	}
}

func TestStatsSubAndLogAttrs(t *testing.T) {
	earlier := Stats{Published: 5, NotSent: 1}
	later := Stats{Published: 8, NotSent: 4, Returned: 1}
	if got, want := later.Sub(earlier), (Stats{Published: 3, NotSent: 3, Returned: 1}); got != want {
		t.Fatalf("Sub = %v, want %v", got, want)
	}

	var b strings.Builder
	slog.New(slog.NewTextHandler(&b, nil)).Info("stats", later.LogAttrs()...)
	for _, want := range []string{"published=8", "not_sent=4", "returned=1", "uncertain=0"} {
		if !strings.Contains(b.String(), want) {
			t.Errorf("log %q lacks %q", b.String(), want)
		}
	}
}

func TestStartStopsOnCancel(t *testing.T) {
	pub := &fakePublisher{}
	g, err := NewGenerator(testConfig(pub))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- g.Start(ctx) }()

	deadline := time.Now().Add(2 * time.Second)
	for pub.count() < 5 {
		if time.Now().After(deadline) {
			t.Fatal("generator did not publish")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Start did not return after cancellation")
	}
}

// Cancelling the generator must not cancel a publish already in flight:
// that would turn a publish about to be confirmed into an uncertain one.
func TestStartDoesNotCancelInFlightPublish(t *testing.T) {
	pub := &fakePublisher{block: make(chan struct{})}
	g, err := NewGenerator(testConfig(pub))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- g.Start(ctx) }()

	time.Sleep(20 * time.Millisecond) // first publish is now blocked
	cancel()
	select {
	case <-done:
		t.Fatal("Start returned while a publish was still in flight")
	case <-time.After(20 * time.Millisecond):
	}

	close(pub.block) // let the publish finish
	if err := <-done; err != nil {
		t.Fatalf("Start = %v", err)
	}
	pub.mu.Lock()
	defer pub.mu.Unlock()
	if len(pub.ctxErrs) == 0 || pub.ctxErrs[0] != nil {
		t.Fatalf("in-flight publish saw a cancelled context: %v", pub.ctxErrs)
	}
}

func TestClassifyUnknownOutcomeName(t *testing.T) {
	if Outcome(99).String() != "unknown" || Uncertain.String() != "uncertain" {
		t.Fatal("outcome names are wrong")
	}
}
