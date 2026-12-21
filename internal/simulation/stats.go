package simulation

import (
	"errors"
	"log/slog"

	"github.com/4hbab/eventpulse/internal/broker"
)

// Outcome is what is known about one publish; see broker/errors.go.
type Outcome int

const (
	Published  Outcome = iota // confirmed and routed
	NotSent                   // not ready, blocked, or timed out before sending
	Uncertain                 // sent, but the broker's answer was lost
	Nacked                    // rejected by the broker
	Returned                  // confirmed but unroutable: a topology defect
	Invalid                   // the message could not be built
	Unexpected                // an error outside the documented outcomes: a bug
	numOutcomes
)

var outcomeNames = [numOutcomes]string{
	"published", "not_sent", "uncertain", "nacked", "returned", "invalid", "unexpected",
}

func (o Outcome) String() string {
	if o < 0 || o >= numOutcomes {
		return "unknown"
	}
	return outcomeNames[o]
}

// classify maps a Publish error to its outcome.
func classify(err error) Outcome {
	switch {
	case err == nil:
		return Published
	case errors.Is(err, broker.ErrInvalidMessage):
		return Invalid
	case errors.Is(err, broker.ErrNotSent):
		return NotSent
	case errors.Is(err, broker.ErrPublishUncertain):
		return Uncertain
	case errors.Is(err, broker.ErrPublishNacked):
		return Nacked
	case errors.Is(err, broker.ErrPublishReturned):
		return Returned
	default:
		return Unexpected
	}
}

// Stats counts publishes by outcome.
type Stats [numOutcomes]int64

// Failed is the number of publishes that did not succeed.
func (s Stats) Failed() int64 {
	var n int64
	for o, c := range s {
		if Outcome(o) != Published {
			n += c
		}
	}
	return n
}

// Sub returns the counts accumulated since an earlier snapshot.
func (s Stats) Sub(earlier Stats) Stats {
	for o := range s {
		s[o] -= earlier[o]
	}
	return s
}

// LogAttrs renders the counts as structured log fields.
func (s Stats) LogAttrs() []any {
	attrs := make([]any, 0, 2*len(s))
	for o, c := range s {
		attrs = append(attrs, slog.Int64(Outcome(o).String(), c))
	}
	return attrs
}
