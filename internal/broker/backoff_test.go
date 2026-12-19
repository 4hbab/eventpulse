package broker

import (
	"context"
	"math"
	"testing"
	"time"
)

func TestBackoffCapGrowsAndCaps(t *testing.T) {
	b := Backoff{Base: 500 * time.Millisecond, Max: 30 * time.Second}
	want := []time.Duration{
		500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second,
		8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second,
	}
	for attempt, w := range want {
		if got := b.Cap(attempt); got != w {
			t.Errorf("Cap(%d) = %s, want %s", attempt, got, w)
		}
	}
}

func TestBackoffCapNeverOverflows(t *testing.T) {
	b := Backoff{Base: time.Nanosecond, Max: time.Duration(math.MaxInt64)}
	for _, attempt := range []int{62, 63, 64, 1000, math.MaxInt32} {
		if got := b.Cap(attempt); got <= 0 || got > b.Max {
			t.Errorf("Cap(%d) = %d, want in (0, Max]", attempt, got)
		}
	}
	b = Backoff{Base: time.Second, Max: time.Hour}
	if got := b.Cap(math.MaxInt32); got != time.Hour {
		t.Errorf("Cap(huge) = %s, want 1h", got)
	}
}

func TestBackoffDelayBounds(t *testing.T) {
	b := Backoff{Base: time.Second, Max: 8 * time.Second}

	// The lowest and highest values the random source can produce.
	lowest := func(int64) int64 { return 0 }
	highest := func(n int64) int64 { return n - 1 }

	for attempt := range 6 {
		if got := b.Delay(attempt, lowest); got != 0 {
			t.Errorf("attempt %d lowest = %s, want 0", attempt, got)
		}
		if got, want := b.Delay(attempt, highest), b.Cap(attempt); got != want {
			t.Errorf("attempt %d highest = %s, want cap %s", attempt, got, want)
		}
	}
}

func TestBackoffDelayAtMaxDuration(t *testing.T) {
	b := Backoff{Base: time.Duration(math.MaxInt64), Max: time.Duration(math.MaxInt64)}
	var gotN int64
	b.Delay(0, func(n int64) int64 { gotN = n; return 0 })
	if gotN <= 0 {
		t.Errorf("rnd called with n=%d, want positive (no overflow)", gotN)
	}
}

func TestSleepIsInterruptedByCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(10 * time.Millisecond); cancel() }()

	start := time.Now()
	if sleep(ctx, time.Hour) {
		t.Fatal("sleep reported completion after cancellation")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("sleep took %s after cancellation", elapsed)
	}
}

func TestSleepCompletes(t *testing.T) {
	if !sleep(context.Background(), time.Millisecond) {
		t.Fatal("sleep did not complete")
	}
}
