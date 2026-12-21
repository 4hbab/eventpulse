package broker

import (
	"errors"
	"fmt"
)

// Publish outcomes. Each one says what the caller knows about a publication;
// test them with errors.Is. The tree is:
//
//	ErrInvalidMessage    not sent; fix the input, do not retry it unchanged
//	ErrNotSent           not sent; safe to retry later with the same ID
//	  ErrNotReady        no ready session
//	    ErrBlocked       broker is refusing publishes (resource alarm)
//	ErrPublishNacked     broker rejected it; retry by policy, alert if repeated
//	ErrPublishReturned   confirmed but routed to no queue: a topology defect
//	ErrPublishUncertain  sent, but the broker's answer was lost; it may or may
//	                     not have been accepted. Retry only with the same ID.
//
// A nil error means RabbitMQ confirmed the message and routed it to at least
// one queue. It is not proof that any consumer has processed it.
var (
	ErrInvalidMessage   = errors.New("invalid message")
	ErrNotSent          = errors.New("publish was not sent")
	ErrNotReady         = fmt.Errorf("%w: broker is not ready", ErrNotSent)
	ErrBlocked          = fmt.Errorf("%w: broker blocked publishing", ErrNotReady)
	ErrPublishNacked    = errors.New("publish was rejected by the broker")
	ErrPublishReturned  = errors.New("publish was unroutable")
	ErrPublishUncertain = errors.New("publish outcome is uncertain")

	// ErrClosed means the client's Run loop has ended.
	ErrClosed = errors.New("broker client is closed")
)

// PublishError describes a failed publication. Its Err wraps exactly one of
// the outcome errors above, plus the underlying cause when there is one.
type PublishError struct {
	MessageID  string
	Exchange   string
	RoutingKey string
	// Generation is the session the publish was sent on. For failures
	// before sending (ErrNotSent), it is the most recently installed
	// session, which may no longer be current; 0 if none was ever ready.
	// Validation failures (ErrInvalidMessage) report 0.
	Generation uint64
	Err        error
}

func (e *PublishError) Error() string {
	return fmt.Sprintf("publish %s to %s/%s (generation %d): %v",
		e.MessageID, e.Exchange, e.RoutingKey, e.Generation, e.Err)
}

func (e *PublishError) Unwrap() error { return e.Err }
