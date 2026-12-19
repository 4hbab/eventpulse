package broker

import (
	"context"
	"math"
	"time"
)

// Backoff is a capped exponential retry policy with full jitter.
//
//	cap(attempt) = min(Max, Base * 2^attempt)
//	delay        = random duration in [0, cap(attempt)]
//
// Jitter spreads reconnects from many clients after a shared broker outage.
type Backoff struct {
	Base time.Duration
	Max  time.Duration
}

// Cap returns the upper bound of the delay for a zero-based attempt number.
// It never overflows, however large attempt is.
func (b Backoff) Cap(attempt int) time.Duration {
	d := b.Base
	for i := 0; i < attempt; i++ {
		if d >= b.Max/2 {
			return b.Max
		}
		d *= 2
	}
	return min(d, b.Max)
}

// Delay picks a jittered delay for attempt. rnd must return a value in
// [0, n), like math/rand/v2.Int64N; injecting it keeps tests deterministic.
func (b Backoff) Delay(attempt int, rnd func(n int64) int64) time.Duration {
	c := int64(b.Cap(attempt))
	if c <= 0 {
		return 0
	}
	if c == math.MaxInt64 {
		return time.Duration(rnd(c))
	}
	return time.Duration(rnd(c + 1))
}

// sleep waits for d or until ctx is cancelled. It reports whether the full
// delay elapsed.
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
