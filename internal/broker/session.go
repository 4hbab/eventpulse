package broker

import (
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// returnBuffer sizes the basic.return listener. Publish is its only reader
// and, with one publish in flight, at most one return is ever pending; the
// headroom only matters if that invariant breaks. amqp091-go abandons a send
// to a full listener after 5s rather than stalling the connection.
const returnBuffer = 16

// session is one generation of connection-bound resources. It is built
// privately by openSession and is visible to publishers only once complete.
type session struct {
	generation uint64
	conn       *amqp.Connection
	ch         *amqp.Channel // publisher channel, in confirm mode

	// returns receives basic.return for mandatory publishes. Only Publish,
	// while holding the publish slot, reads it.
	returns chan amqp.Return
	// blocked is true while RabbitMQ has blocked publishing (resource alarm).
	blocked atomic.Bool

	// Buffered (cap 1): the library sends at most one error, then closes.
	// Buffering means an unread notification can never block the library.
	connClosed chan *amqp.Error
	chanClosed chan *amqp.Error

	readyAt   time.Time
	closeOnce sync.Once
}

// openSession builds a complete session or nothing. On any failure every
// resource created so far is closed and the caller gets an error.
func (c *Client) openSession(gen uint64) (_ *session, err error) {
	logger := c.logger.With("generation", gen)

	props := amqp.NewConnectionProperties()
	props.SetClientConnectionName(c.cfg.Name)
	conn, err := amqp.DialConfig(c.cfg.URL, amqp.Config{
		Heartbeat:  c.cfg.Heartbeat,
		Properties: props,
		Locale:     "en_US", // amqp.Dial sets this; DialConfig does not
		Dial:       amqp.DefaultDial(c.cfg.DialTimeout),
		// EventPulse owns recovery (see Client.Run). The library's own
		// automatic recovery stays off: two recovery loops would fight.
		Recovery: nil,
	})
	if err != nil {
		// Dial errors name host:port only, never credentials.
		return nil, fmt.Errorf("dial: %w", err)
	}
	s := &session{generation: gen, conn: conn}
	defer func() {
		if err != nil {
			s.close(c.cfg.CloseTimeout)
		}
	}()

	c.setState(StateInitializing)
	logger.Debug("broker connected, initializing session")

	// Register close listeners first so nothing that happens during
	// initialization can go unnoticed.
	s.connClosed = conn.NotifyClose(make(chan *amqp.Error, 1))

	if s.ch, err = conn.Channel(); err != nil {
		return nil, fmt.Errorf("open publisher channel: %w", err)
	}
	s.chanClosed = s.ch.NotifyClose(make(chan *amqp.Error, 1))

	if err = s.ch.Confirm(false); err != nil {
		return nil, fmt.Errorf("enable confirm mode: %w", err)
	}

	s.returns = s.ch.NotifyReturn(make(chan amqp.Return, returnBuffer))

	// The library closes this when the connection closes, so the goroutine
	// ends with the session.
	blocked := conn.NotifyBlocked(make(chan amqp.Blocking, 4))
	c.wg.Go(func() {
		for b := range blocked {
			s.blocked.Store(b.Active)
			if b.Active {
				logger.Warn("broker blocked publishing", "reason", b.Reason)
			} else {
				logger.Info("broker unblocked publishing")
			}
		}
	})

	if err = SetupTopology(s.ch, c.cfg.Topology, logger); err != nil {
		return nil, fmt.Errorf("declare topology: %w", err)
	}

	return s, nil
}

// close closes the connection, which also closes the channel and every
// notification listener. It is safe to call more than once and never waits
// longer than timeout for the broker.
func (s *session) close(timeout time.Duration) {
	s.closeOnce.Do(func() {
		_ = s.conn.CloseDeadline(time.Now().Add(timeout))
	})
}

// takeReturn reports the return for the publish that just completed, if any.
// The caller must hold the publish slot.
func (s *session) takeReturn() *amqp.Return {
	select {
	case r, ok := <-s.returns:
		if ok {
			return &r
		}
	default:
	}
	return nil
}

// discardLateReturns drops returns that belong to earlier publishes. That
// happens only when a publish gave up waiting (uncertain) and the broker
// then returned it, so each one is logged: it resolves an uncertain outcome.
// The caller must hold the publish slot.
func (s *session) discardLateReturns(logger *slog.Logger) {
	for {
		select {
		case r, ok := <-s.returns:
			if !ok {
				return
			}
			logger.Warn("late return for an earlier uncertain publish: it was unroutable",
				"message_id", r.MessageId,
				"exchange", r.Exchange,
				"routing_key", r.RoutingKey,
				"reply_code", r.ReplyCode,
				"generation", s.generation,
			)
		default:
			return
		}
	}
}

func closeError(what string, e *amqp.Error, ok bool) error {
	if !ok || e == nil {
		return fmt.Errorf("%s closed", what)
	}
	return fmt.Errorf("%s closed: %w", what, e)
}
