// Package simulation generates synthetic tracking events and publishes them,
// counting every publish outcome so that failures stay visible.
package simulation

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/4hbab/eventpulse/internal/broker"
	"github.com/4hbab/eventpulse/internal/event"
	"github.com/rs/xid"
)

// Publisher is the narrow publishing dependency the generator needs.
type Publisher interface {
	Publish(ctx context.Context, m broker.Message) error
}

// maxRate keeps time.Second/rate above zero, which time.NewTicker requires.
const maxRate = int(time.Second)

// Config configures a Generator. Rand, NewID and Now are optional and exist
// so tests can make generated events deterministic.
type Config struct {
	Publisher  Publisher
	Exchange   string
	EventTypes []event.EventType
	Rate       int // events per second
	Logger     *slog.Logger

	Rand  *rand.Rand       // default: randomly seeded
	NewID func() string    // default: xid
	Now   func() time.Time // default: time.Now
}

// Generator publishes Rate events per second until its context ends.
//
// It never retries. A failed publish is counted by outcome and the event is
// dropped: retrying an uncertain publish before consumers can deduplicate
// would only hide duplicates, and the counters make every loss visible.
type Generator struct {
	cfg    Config
	counts [numOutcomes]atomic.Int64
}

// NewGenerator validates cfg and returns a generator.
func NewGenerator(cfg Config) (*Generator, error) {
	var errs []error
	if cfg.Publisher == nil {
		errs = append(errs, errors.New("publisher is required"))
	}
	if cfg.Exchange == "" {
		errs = append(errs, errors.New("exchange is required"))
	}
	if len(cfg.EventTypes) == 0 {
		errs = append(errs, errors.New("at least one event type is required"))
	}
	if cfg.Rate <= 0 || cfg.Rate > maxRate {
		errs = append(errs, fmt.Errorf("rate must be between 1 and %d events per second, got %d", maxRate, cfg.Rate))
	}
	if cfg.Logger == nil {
		errs = append(errs, errors.New("logger is required"))
	}
	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("simulation: %w", err)
	}

	if cfg.Rand == nil {
		cfg.Rand = rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	}
	if cfg.NewID == nil {
		cfg.NewID = func() string { return xid.New().String() }
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	cfg.EventTypes = append([]event.EventType(nil), cfg.EventTypes...) // own a copy
	return &Generator{cfg: cfg}, nil
}

// Start publishes until ctx is cancelled and then returns nil. A publish
// already in flight is allowed to finish (bounded by the publisher's own
// timeout) rather than being cancelled into an uncertain outcome.
func (g *Generator) Start(ctx context.Context) error {
	interval := time.Second / time.Duration(g.cfg.Rate)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	g.cfg.Logger.Info("generator started", "rate", g.cfg.Rate, "exchange", g.cfg.Exchange, "interval", interval)
	for {
		select {
		case <-ctx.Done():
			g.cfg.Logger.Info("generator stopped", g.Stats().LogAttrs()...)
			return nil
		case <-ticker.C:
			// One event per tick; ticks missed while a publish was slow are
			// dropped by the ticker, so a slow broker lowers the rate
			// instead of building a backlog.
			g.publishOne(context.WithoutCancel(ctx))
		}
	}
}

func (g *Generator) publishOne(ctx context.Context) {
	evt := g.nextEvent()
	err := g.cfg.Publisher.Publish(ctx, broker.Message{
		Exchange:   g.cfg.Exchange,
		RoutingKey: string(evt.Type),
		ID:         evt.ID, // the event's identity, stable if it were retried
		Type:       string(evt.Type),
		Schema:     event.Schema,
		Payload:    evt,
	})
	outcome := classify(err)
	g.counts[outcome].Add(1)

	// Individual failures are logged at debug level: during an outage there
	// is one per tick. The periodic stats line reports them at warn level.
	if err != nil {
		g.cfg.Logger.Debug("publish failed", "outcome", outcome, "error", err)
	}
}

// nextEvent builds one synthetic event. It uses only the configured random
// source, ID generator and clock, so a seeded Config yields the same events.
func (g *Generator) nextEvent() event.TrackingEvent {
	r := g.cfg.Rand
	t := g.cfg.EventTypes[r.IntN(len(g.cfg.EventTypes))]
	return event.TrackingEvent{
		ID:        g.cfg.NewID(),
		Type:      t,
		UserID:    fmt.Sprintf("user-%d", r.IntN(1000)),
		SessionID: fmt.Sprintf("sess-%d", r.IntN(100)),
		Page:      pages[r.IntN(len(pages))],
		Timestamp: g.cfg.Now().UTC(),
		Metadata:  randomMetadata(r, t),
	}
}

// Stats returns a snapshot of publish outcomes so far.
func (g *Generator) Stats() Stats {
	var s Stats
	for o := range numOutcomes {
		s[o] = g.counts[o].Load()
	}
	return s
}

var pages = []string{
	"/home", "/products", "/products/123", "/cart",
	"/checkout", "/about", "/blog", "/blog/go-pubsub",
	"/signup", "/login", "/dashboard", "/settings",
}

func randomMetadata(r *rand.Rand, t event.EventType) map[string]any {
	switch t {
	case event.Purchase:
		return map[string]any{
			"amount":   float64(r.IntN(20000)) / 100, // whole cents
			"currency": "USD",
			"items":    r.IntN(5) + 1,
		}
	case event.Click:
		return map[string]any{
			"element": []string{"button", "link", "image", "nav"}[r.IntN(4)],
			"x":       r.IntN(1920),
			"y":       r.IntN(1080),
		}
	case event.Signup:
		return map[string]any{
			"method": []string{"email", "google", "github"}[r.IntN(3)],
		}
	default:
		return nil
	}
}
