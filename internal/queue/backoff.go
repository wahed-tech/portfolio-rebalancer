package queue

import (
	"math/rand/v2"
	"time"
)

// Backoff returns how long to wait before redelivering a message whose attempt-th try
// failed: 2s, 4s, 8s, 16s, each jittered by up to ±25%.
//
// A flat interval hammers a struggling dependency exactly when it needs room to recover,
// and without jitter a batch of messages that failed together all comes back at the same
// instant and recreates the load that caused the failure.
func Backoff(attempt int, base, maxDelay time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}

	// Capped so the doubling cannot overflow the int64 behind time.Duration and wrap
	// around into a negative delay.
	const maxDoublings = 16

	delay := base
	for range min(attempt-1, maxDoublings) {
		delay *= 2
	}
	if delay > maxDelay || delay <= 0 {
		delay = maxDelay
	}

	spread := int64(delay) / 2
	jitter := rand.Int64N(spread+1) - spread/2

	return time.Duration(int64(delay) + jitter)
}
