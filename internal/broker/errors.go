package broker

import "errors"

var (
	// ErrNotReady means no ready session existed, so nothing was sent.
	// Retrying later with the same message ID is safe.
	ErrNotReady = errors.New("broker is not ready")

	// ErrClosed means the client's Run loop has ended.
	ErrClosed = errors.New("broker client is closed")
)
