package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// maxShortString is the AMQP limit for shortstr fields such as MessageId,
// Type, exchange names and routing keys.
const maxShortString = 255

// Message is one publication.
type Message struct {
	Exchange   string
	RoutingKey string
	// ID identifies the logical event and becomes the AMQP MessageId. Reuse
	// the same ID on every retry so consumers can deduplicate.
	ID string
	// Type is the AMQP type property, e.g. "event.click". Optional.
	Type string
	// Schema names the payload's schema and version; sent as the "schema"
	// header. Optional.
	Schema string
	// Payload is encoded as JSON.
	Payload any
}

func (m Message) validate() error {
	for _, f := range []struct{ name, value string }{
		{"exchange", m.Exchange},
		{"routing key", m.RoutingKey},
		{"message ID", m.ID},
	} {
		if f.value == "" {
			return fmt.Errorf("%w: %s is required", ErrInvalidMessage, f.name)
		}
	}
	for _, f := range []struct{ name, value string }{
		{"exchange", m.Exchange},
		{"routing key", m.RoutingKey},
		{"message ID", m.ID},
		{"type", m.Type},
	} {
		if len(f.value) > maxShortString {
			return fmt.Errorf("%w: %s is longer than %d bytes", ErrInvalidMessage, f.name, maxShortString)
		}
	}
	return nil
}

// Publish sends m as persistent JSON and waits for the broker's verdict,
// for at most the configured PublishTimeout (or ctx's deadline, if sooner).
// It returns nil only when RabbitMQ confirmed the message and routed it to a
// queue; otherwise a *PublishError wrapping one outcome from errors.go.
//
// Publishes are serialized on one channel with one confirmation in flight.
// That keeps correlation exact at the cost of throughput (about one publish
// per broker round trip); see the note on routing below.
func (c *Client) Publish(ctx context.Context, m Message) error {
	fail := func(gen uint64, err error) error {
		return &PublishError{MessageID: m.ID, Exchange: m.Exchange, RoutingKey: m.RoutingKey, Generation: gen, Err: err}
	}

	if err := m.validate(); err != nil {
		return fail(0, err)
	}
	body, err := json.Marshal(m.Payload)
	if err != nil {
		return fail(0, fmt.Errorf("%w: encoding payload: %w", ErrInvalidMessage, err))
	}

	ctx, cancel := context.WithTimeout(ctx, c.cfg.PublishTimeout)
	defer cancel()

	// Fail fast, without queueing behind other publishers, when nothing
	// would be sent anyway.
	if _, err := c.publishableSession(); err != nil {
		return fail(c.Generation(), err)
	}

	select {
	case c.publishSlot <- struct{}{}:
		defer func() { <-c.publishSlot }()
	case <-ctx.Done():
		return fail(c.Generation(), fmt.Errorf("%w: waiting for the publisher channel: %w", ErrNotSent, ctx.Err()))
	}

	// Snapshot again now that we own the channel; the session may have
	// changed while we waited.
	s, err := c.publishableSession()
	if err != nil {
		return fail(c.Generation(), err)
	}
	s.discardLateReturns(c.logger)

	headers := amqp.Table{}
	if m.Schema != "" {
		headers["schema"] = m.Schema
	}
	msg := amqp.Publishing{
		MessageId:    m.ID,
		Type:         m.Type,
		AppId:        c.cfg.Name,
		Timestamp:    time.Now().UTC(),
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Headers:      headers,
		Body:         body,
	}

	// mandatory=true: an unroutable message comes back as basic.return
	// instead of being silently dropped.
	var o observation
	confirm, err := s.ch.PublishWithDeferredConfirmWithContext(ctx, m.Exchange, m.RoutingKey, true, false, msg)
	o.sendErr = err
	if err == nil {
		if confirm == nil { // only possible if confirm mode were off
			o.sendErr = errors.New("channel is not in confirm mode")
		} else {
			o.acked, o.waitErr = confirm.WaitContext(ctx)
			o.channelClosed = s.ch.IsClosed()
			// Routing is known exactly. RabbitMQ sends basic.return before
			// basic.ack for an unroutable mandatory message, and amqp091-go
			// (verified for v1.14 through v1.17) handles both on the
			// connection's single reader goroutine, in order: the return is
			// in s.returns before the confirmation resolves. Only one
			// publish is in flight, so any return present now belongs to
			// this message. Guarded by TestIntegrationReturnCorrelation;
			// re-check this when upgrading amqp091-go.
			//
			// Take it even when the message was nacked: classify gives the
			// nack priority, and a return left in the buffer would later be
			// misreported as belonging to an uncertain publish.
			if o.waitErr == nil {
				o.returned = s.takeReturn()
			}
		}
	}

	if err := classify(o); err != nil {
		return fail(s.generation, err)
	}
	return nil
}

// publishableSession returns the current session if publishes should go to it.
func (c *Client) publishableSession() (*session, error) {
	s := c.readySession()
	switch {
	case s == nil:
		return nil, ErrNotReady
	case s.blocked.Load():
		return nil, ErrBlocked
	}
	return s, nil
}

// observation is everything Publish saw about one publication.
type observation struct {
	sendErr       error        // from sending the message
	acked         bool         // the confirmation's verdict
	waitErr       error        // from waiting for the confirmation
	channelClosed bool         // the channel was closed once waiting ended
	returned      *amqp.Return // the broker returned the message
}

// classify turns an observation into exactly one outcome. It is a pure
// function so every branch can be unit tested without a broker.
func classify(o observation) error {
	switch {
	case o.sendErr != nil:
		// amqp091-go returns these before writing anything.
		if errors.Is(o.sendErr, amqp.ErrClosed) {
			return fmt.Errorf("%w: channel closed before sending", ErrNotReady)
		}
		if errors.Is(o.sendErr, context.Canceled) || errors.Is(o.sendErr, context.DeadlineExceeded) {
			return fmt.Errorf("%w: %w", ErrNotSent, o.sendErr)
		}
		// Anything else is an I/O failure part-way through writing frames.
		return fmt.Errorf("%w: sending failed: %w", ErrPublishUncertain, o.sendErr)

	case o.waitErr != nil:
		return fmt.Errorf("%w: no confirmation before the deadline: %w", ErrPublishUncertain, o.waitErr)

	case !o.acked && o.channelClosed:
		// The library resolves pending confirmations as not-acked when the
		// channel closes, which is indistinguishable from a real nack.
		return fmt.Errorf("%w: channel closed before the confirmation arrived", ErrPublishUncertain)

	case !o.acked:
		return ErrPublishNacked

	case o.returned != nil:
		return fmt.Errorf("%w: %d %s", ErrPublishReturned, o.returned.ReplyCode, o.returned.ReplyText)
	}
	return nil
}
