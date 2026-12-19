package broker

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

// ClientConfig describes how to reach RabbitMQ and what a session needs.
type ClientConfig struct {
	// URL contains credentials. It is used only to dial and is never logged.
	URL string
	// Address is the broker address with credentials removed, for logs.
	Address string
	// Name is advertised to RabbitMQ and shown in the management UI.
	Name string

	Heartbeat time.Duration
	// DialTimeout bounds the TCP and AMQP handshake. Defaults to 10s.
	DialTimeout time.Duration
	// CloseTimeout bounds closing a session's connection. Defaults to 5s.
	CloseTimeout time.Duration

	Backoff Backoff
	// Topology is declared on every new session before it becomes ready.
	Topology TopologyConfig
}

const (
	defaultDialTimeout  = 10 * time.Second
	defaultCloseTimeout = 5 * time.Second
)

// Client owns every connection-bound resource: the connection, the publisher
// channel, confirm mode, notification listeners, and topology. Together they
// form one session that is built, installed, invalidated, and rebuilt as a
// unit. Publishers never hold a channel; they ask for the current session.
type Client struct {
	cfg    ClientConfig
	logger *slog.Logger
	jitter func(n int64) int64

	mu         sync.RWMutex
	state      State
	current    *session      // non-nil only while state is Ready
	generation uint64        // generation of the last installed session
	readyCh    chan struct{} // closed while state is Ready; replaced on leaving Ready

	// publishMu serializes publishes on the single publisher channel.
	publishMu sync.Mutex

	started atomic.Bool
	done    chan struct{} // closed when Run returns
	wg      sync.WaitGroup
}

// NewClient creates a client. Nothing connects until Run is called.
func NewClient(cfg ClientConfig, logger *slog.Logger) *Client {
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = defaultDialTimeout
	}
	if cfg.CloseTimeout <= 0 {
		cfg.CloseTimeout = defaultCloseTimeout
	}
	return &Client{
		cfg:     cfg,
		logger:  logger.With("broker", cfg.Address),
		jitter:  rand.Int64N,
		state:   StateDisconnected,
		readyCh: make(chan struct{}),
		done:    make(chan struct{}),
	}
}

// Run keeps a ready session available until ctx is cancelled, rebuilding the
// whole session with jittered backoff whenever the connection or channel
// closes. It returns after the session is closed and every goroutine the
// client started has stopped. Run may be called only once.
//
// Dialing and topology declaration are not context-aware in amqp091-go
// v1.11, so cancellation during an attempt takes effect when the attempt
// ends, bounded by DialTimeout and the heartbeat.
func (c *Client) Run(ctx context.Context) error {
	if !c.started.CompareAndSwap(false, true) {
		return errors.New("broker: Run called more than once")
	}
	defer close(c.done)
	defer c.setState(StateClosed)
	defer c.wg.Wait()

	failures := 0
	for {
		if ctx.Err() != nil {
			c.setState(StateClosing)
			return nil
		}

		gen := c.Generation() + 1
		c.setState(StateConnecting)
		s, err := c.openSession(gen)
		if err != nil {
			c.setState(StateDisconnected)
			if !c.waitBeforeRetry(ctx, failures, gen, err) {
				continue // cancelled: the loop head handles shutdown
			}
			failures++
			continue
		}

		c.install(s)
		c.logger.Info("broker session ready", "generation", gen, "state", StateReady)

		err = c.waitForSessionEnd(ctx, s)
		c.invalidate(s)
		s.close(c.cfg.CloseTimeout)
		if ctx.Err() != nil {
			continue
		}

		// A session that stayed up for a while proves the broker is healthy,
		// so start the backoff over. One that dies immediately (e.g. a
		// topology conflict on a fresh connection) keeps backing off.
		if time.Since(s.readyAt) >= c.cfg.Backoff.Max {
			failures = 0
		}
		c.logger.Warn("broker session ended", "generation", gen, "state", StateDisconnected, "error", err)
		if c.waitBeforeRetry(ctx, failures, gen+1, err) {
			failures++
		}
	}
}

// waitBeforeRetry logs one structured event per attempt and sleeps. It
// reports false if ctx was cancelled during the wait.
func (c *Client) waitBeforeRetry(ctx context.Context, failures int, gen uint64, cause error) bool {
	delay := c.cfg.Backoff.Delay(failures, c.jitter)
	c.logger.Warn("reconnect_attempt",
		"attempt", failures+1,
		"delay", delay.Round(time.Millisecond),
		"generation", gen,
		"error", cause,
	)
	return sleep(ctx, delay)
}

func (c *Client) waitForSessionEnd(ctx context.Context, s *session) error {
	select {
	case <-ctx.Done():
		return nil
	case e, ok := <-s.connClosed:
		return closeError("connection", e, ok)
	case e, ok := <-s.chanClosed:
		return closeError("channel", e, ok)
	}
}

// WaitReady blocks until a session is ready, ctx ends, or Run returns.
func (c *Client) WaitReady(ctx context.Context) error {
	for {
		c.mu.RLock()
		state, ch := c.state, c.readyCh
		c.mu.RUnlock()
		if state == StateReady {
			return nil
		}
		select {
		case <-ch:
		case <-c.done:
			return ErrClosed
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// State returns the current lifecycle state.
func (c *Client) State() State {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.state
}

// Ready reports whether new publishes should be sent to this client.
func (c *Client) Ready() bool { return c.State() == StateReady }

// Generation returns the generation of the most recently installed session.
func (c *Client) Generation() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.generation
}

// readySession returns the current session, or nil if none is ready.
func (c *Client) readySession() *session {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.current
}

// install publishes a fully initialized session. The lock is held only for
// the swap; all network I/O happened before.
func (c *Client) install(s *session) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s.readyAt = time.Now()
	c.current = s
	c.generation = s.generation
	c.setStateLocked(StateReady)
}

// invalidate clears s only if it is still the current session, so a late
// notification from an old generation can never take down a newer one.
func (c *Client) invalidate(s *session) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.current != s {
		return
	}
	c.current = nil
	c.setStateLocked(StateDisconnected)
}

func (c *Client) setState(s State) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.setStateLocked(s)
}

func (c *Client) setStateLocked(s State) {
	old := c.state
	if old == s {
		return
	}
	c.state = s
	switch {
	case s == StateReady:
		close(c.readyCh)
	case old == StateReady:
		c.readyCh = make(chan struct{})
	}
	if s != StateReady {
		c.current = nil
	}
	c.logger.Debug("broker state", "from", old, "to", s, "generation", c.generation)
}
