package broker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"
)

func testClient(t *testing.T, url string) *Client {
	t.Helper()
	return NewClient(ClientConfig{
		URL:         url,
		Address:     "test",
		DialTimeout: time.Second,
		Backoff:     Backoff{Base: time.Hour, Max: time.Hour},
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

// closedPortURL returns an AMQP URL whose port refuses connections.
func closedPortURL(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	return "amqp://guest:guest@" + addr + "/"
}

func TestStaleSessionCannotInvalidateCurrent(t *testing.T) {
	c := testClient(t, "")
	old := &session{generation: 3}
	cur := &session{generation: 4}

	c.install(old)
	c.install(cur)
	c.invalidate(old) // late notification from generation 3

	if !c.Ready() || c.readySession() != cur || c.Generation() != 4 {
		t.Fatalf("stale invalidate affected current session: state=%s gen=%d", c.State(), c.Generation())
	}

	c.invalidate(cur)
	if c.Ready() || c.readySession() != nil {
		t.Fatalf("current session not invalidated: state=%s", c.State())
	}
	if c.Generation() != 4 {
		t.Fatalf("generation changed on invalidate: %d", c.Generation())
	}
}

func TestSessionVisibleOnlyWhenReady(t *testing.T) {
	c := testClient(t, "")
	for _, st := range []State{StateDisconnected, StateConnecting, StateInitializing, StateClosing, StateClosed} {
		c.install(&session{generation: 1})
		c.setState(st)
		if c.readySession() != nil {
			t.Errorf("session visible in state %s", st)
		}
	}
}

func TestWaitReadyUnblocksOnInstall(t *testing.T) {
	c := testClient(t, "")
	result := make(chan error, 1)
	go func() { result <- c.WaitReady(context.Background()) }()

	select {
	case err := <-result:
		t.Fatalf("WaitReady returned before ready: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	c.install(&session{generation: 1})
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("WaitReady: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("WaitReady did not unblock")
	}
}

func TestWaitReadyAfterLeavingReady(t *testing.T) {
	c := testClient(t, "")
	s := &session{generation: 1}
	c.install(s)
	c.invalidate(s)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := c.WaitReady(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitReady after invalidate = %v, want deadline exceeded", err)
	}

	c.install(&session{generation: 2})
	if err := c.WaitReady(context.Background()); err != nil {
		t.Fatalf("WaitReady after reinstall: %v", err)
	}
}

func TestPublishWithoutSessionIsNotReady(t *testing.T) {
	c := testClient(t, "")
	err := c.Publish(context.Background(), "x", "y", map[string]string{"a": "b"})
	if !errors.Is(err, ErrNotReady) {
		t.Fatalf("Publish = %v, want ErrNotReady", err)
	}
}

func TestPublishRejectsUnmarshalableBeforeReadiness(t *testing.T) {
	c := testClient(t, "")
	err := c.Publish(context.Background(), "x", "y", make(chan int))
	if err == nil || errors.Is(err, ErrNotReady) {
		t.Fatalf("Publish = %v, want marshal error", err)
	}
}

func TestRunStopsPromptlyDuringBackoff(t *testing.T) {
	c := testClient(t, closedPortURL(t)) // dial fails fast, then backs off for up to 1h
	c.jitter = func(n int64) int64 { return n - 1 }

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()

	time.Sleep(100 * time.Millisecond) // let the first attempt fail
	if c.Ready() {
		t.Fatal("client ready without a broker")
	}
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop during backoff")
	}
	if c.State() != StateClosed {
		t.Fatalf("state after Run = %s, want closed", c.State())
	}
	if err := c.WaitReady(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("WaitReady after Run = %v, want ErrClosed", err)
	}
}

func TestRunOnlyOnce(t *testing.T) {
	c := testClient(t, closedPortURL(t))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.Run(ctx); err != nil {
		t.Fatalf("first Run: %v", err)
	}
	if err := c.Run(ctx); err == nil {
		t.Fatal("second Run succeeded")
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
	err := c.Publish(ctx, "x", "y", "payload")

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Publish = %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Publish waited %s past its deadline", elapsed)
	}
}

// When no session is ready, callers get ErrNotReady at once instead of
// queueing behind a publish that is already in flight.
func TestPublishNotReadyDoesNotQueue(t *testing.T) {
	c := testClient(t, "")
	c.publishSlot <- struct{}{}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	if err := c.Publish(ctx, "x", "y", "payload"); !errors.Is(err, ErrNotReady) {
		t.Fatalf("Publish = %v, want ErrNotReady", err)
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("not-ready Publish took %s; it queued", elapsed)
	}
}
