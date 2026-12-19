package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/rs/xid"
)

// Publish sends payload as persistent JSON on the current session and waits
// for the broker's confirmation. It returns ErrNotReady, without sending, if
// no session is ready.
//
// Publishes are serialized on one channel with one confirmation in flight.
// That keeps confirm correlation simple at the cost of throughput (about one
// publish per broker round trip).
func (c *Client) Publish(ctx context.Context, exchange, routingKey string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshalling message: %w", err)
	}

	// Fail fast without queueing behind other publishers.
	if c.readySession() == nil {
		return ErrNotReady
	}

	select {
	case c.publishSlot <- struct{}{}:
		defer func() { <-c.publishSlot }()
	case <-ctx.Done():
		return fmt.Errorf("waiting for the publisher channel: %w", ctx.Err())
	}

	// Snapshot the session. If it fails mid-publish, the channel closes and
	// the pending confirmation resolves as not acked, so nothing hangs.
	s := c.readySession()
	if s == nil {
		return ErrNotReady
	}

	msg := amqp.Publishing{
		MessageId:    xid.New().String(),
		Timestamp:    time.Now(),
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Body:         body,
	}

	confirm, err := s.ch.PublishWithDeferredConfirmWithContext(ctx, exchange, routingKey, false, false, msg)
	if err != nil {
		return fmt.Errorf("publishing to %s/%s: %w", exchange, routingKey, err)
	}

	acked, err := confirm.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("waiting for confirm: %w", err)
	}
	if !acked {
		return errors.New("publish not confirmed by broker")
	}
	return nil
}
