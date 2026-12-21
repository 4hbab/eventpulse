package broker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func validMessage() Message {
	return Message{Exchange: "events.topic", RoutingKey: "event.click", ID: "evt-1", Payload: map[string]int{"n": 1}}
}

func TestPublishRejectsInvalidMessages(t *testing.T) {
	long := strings.Repeat("x", maxShortString+1)
	tests := map[string]func(*Message){
		"no exchange":       func(m *Message) { m.Exchange = "" },
		"no routing key":    func(m *Message) { m.RoutingKey = "" },
		"no id":             func(m *Message) { m.ID = "" },
		"long id":           func(m *Message) { m.ID = long },
		"long routing key":  func(m *Message) { m.RoutingKey = long },
		"long type":         func(m *Message) { m.Type = long },
		"unencodable value": func(m *Message) { m.Payload = make(chan int) },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			c := testClient(t, "")
			c.install(&session{generation: 1}) // ready, so only validation can fail
			m := validMessage()
			mutate(&m)

			err := c.Publish(context.Background(), m)
			if !errors.Is(err, ErrInvalidMessage) {
				t.Fatalf("Publish = %v, want ErrInvalidMessage", err)
			}
			if errors.Is(err, ErrNotSent) || errors.Is(err, ErrPublishUncertain) {
				t.Fatalf("invalid message classified as retryable: %v", err)
			}
		})
	}
}

func TestPublishNotReady(t *testing.T) {
	c := testClient(t, "")
	err := c.Publish(context.Background(), validMessage())
	if !errors.Is(err, ErrNotReady) || !errors.Is(err, ErrNotSent) {
		t.Fatalf("Publish = %v, want ErrNotReady (a kind of ErrNotSent)", err)
	}
	var pe *PublishError
	if !errors.As(err, &pe) || pe.MessageID != "evt-1" || pe.RoutingKey != "event.click" {
		t.Fatalf("error does not identify the message: %#v", err)
	}
}

func TestPublishBlocked(t *testing.T) {
	c := testClient(t, "")
	s := &session{generation: 1}
	c.install(s)
	s.blocked.Store(true)

	if c.Ready() {
		t.Fatal("Ready() is true while the broker blocks publishing")
	}
	err := c.Publish(context.Background(), validMessage())
	if !errors.Is(err, ErrBlocked) || !errors.Is(err, ErrNotReady) {
		t.Fatalf("Publish = %v, want ErrBlocked (a kind of ErrNotReady)", err)
	}

	s.blocked.Store(false)
	if !c.Ready() {
		t.Fatal("Ready() is false after the broker unblocked")
	}
}

// A publisher stuck waiting for a confirmation must not make other callers
// wait past their own deadlines.
func TestPublishWaitForChannelHonorsDeadline(t *testing.T) {
	c := testClient(t, "")
	c.install(&session{generation: 1})
	c.publishSlot <- struct{}{} // another publish holds the channel

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := c.Publish(ctx, validMessage())

	if !errors.Is(err, ErrNotSent) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Publish = %v, want ErrNotSent wrapping deadline exceeded", err)
	}
	if errors.Is(err, ErrPublishUncertain) {
		t.Fatalf("a publish that was never sent is reported uncertain: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Publish waited %s past its deadline", elapsed)
	}
}

// Every publish has a deadline even if the caller's context has none.
func TestPublishAppliesPublishTimeout(t *testing.T) {
	c := testClient(t, "")
	c.cfg.PublishTimeout = 30 * time.Millisecond
	c.install(&session{generation: 1})
	c.publishSlot <- struct{}{}

	done := make(chan error, 1)
	go func() { done <- c.Publish(context.Background(), validMessage()) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Publish = %v, want deadline exceeded", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Publish without a caller deadline never timed out")
	}
}

// When no session is ready, callers get ErrNotReady at once instead of
// queueing behind a publish that is already in flight.
func TestPublishNotReadyDoesNotQueue(t *testing.T) {
	c := testClient(t, "")
	c.publishSlot <- struct{}{}

	start := time.Now()
	if err := c.Publish(context.Background(), validMessage()); !errors.Is(err, ErrNotReady) {
		t.Fatalf("Publish = %v, want ErrNotReady", err)
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("not-ready Publish took %s; it queued", elapsed)
	}
}

func TestClassify(t *testing.T) {
	ioErr := io.ErrUnexpectedEOF
	ret := &amqp.Return{ReplyCode: 312, ReplyText: "NO_ROUTE"}

	tests := []struct {
		name string
		obs  observation
		want error // nil means success
		not  []error
	}{
		{"confirmed and routed", observation{acked: true}, nil, nil},
		{"channel closed before send", observation{sendErr: amqp.ErrClosed}, ErrNotReady, []error{ErrPublishUncertain}},
		{"deadline before send", observation{sendErr: context.DeadlineExceeded}, ErrNotSent, []error{ErrPublishUncertain}},
		{"cancelled before send", observation{sendErr: context.Canceled}, ErrNotSent, []error{ErrPublishUncertain}},
		{"io error while sending", observation{sendErr: ioErr}, ErrPublishUncertain, []error{ErrNotSent}},
		{"deadline waiting for confirm", observation{waitErr: context.DeadlineExceeded}, ErrPublishUncertain, []error{ErrNotSent}},
		{"channel closed while waiting", observation{acked: false, channelClosed: true}, ErrPublishUncertain, []error{ErrPublishNacked}},
		{"nacked", observation{acked: false}, ErrPublishNacked, []error{ErrPublishUncertain}},
		{"returned", observation{acked: true, returned: ret}, ErrPublishReturned, []error{ErrPublishNacked}},
		{"nack wins over return", observation{acked: false, returned: ret}, ErrPublishNacked, []error{ErrPublishReturned}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := classify(tt.obs)
			if tt.want == nil {
				if got != nil {
					t.Fatalf("classify = %v, want success", got)
				}
				return
			}
			if !errors.Is(got, tt.want) {
				t.Fatalf("classify = %v, want %v", got, tt.want)
			}
			for _, not := range tt.not {
				if errors.Is(got, not) {
					t.Errorf("classify = %v, must not match %v", got, not)
				}
			}
		})
	}
}

func TestClassifyKeepsCause(t *testing.T) {
	err := classify(observation{sendErr: io.ErrUnexpectedEOF})
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("cause lost: %v", err)
	}
	err = classify(observation{acked: true, returned: &amqp.Return{ReplyCode: 312, ReplyText: "NO_ROUTE"}})
	if !strings.Contains(err.Error(), "312 NO_ROUTE") {
		t.Fatalf("return details lost: %v", err)
	}
}

func TestTakeReturnAndLateReturns(t *testing.T) {
	s := &session{returns: make(chan amqp.Return, returnBuffer)}
	if s.takeReturn() != nil {
		t.Fatal("takeReturn on an empty channel returned something")
	}

	s.returns <- amqp.Return{MessageId: "old"}
	s.returns <- amqp.Return{MessageId: "older"}
	s.discardLateReturns(testClient(t, "").logger)
	if s.takeReturn() != nil {
		t.Fatal("late returns were not discarded")
	}

	s.returns <- amqp.Return{MessageId: "evt-1"}
	if r := s.takeReturn(); r == nil || r.MessageId != "evt-1" {
		t.Fatalf("takeReturn = %v, want evt-1", r)
	}

	close(s.returns) // session closed
	if s.takeReturn() != nil {
		t.Fatal("takeReturn on a closed channel returned something")
	}
	s.discardLateReturns(testClient(t, "").logger) // must not spin forever
}

func TestPublishErrorMessage(t *testing.T) {
	err := &PublishError{MessageID: "evt-1", Exchange: "ex", RoutingKey: "rk", Generation: 3, Err: ErrPublishNacked}
	want := fmt.Sprintf("publish evt-1 to ex/rk (generation 3): %v", ErrPublishNacked)
	if err.Error() != want {
		t.Fatalf("Error() = %q, want %q", err.Error(), want)
	}
}
