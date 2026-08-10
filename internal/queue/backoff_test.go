package queue

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

const (
	testBase = 2 * time.Second
	testMax  = 30 * time.Second
)

// The nominal delay doubles per attempt; jitter moves each result by at most ±25%, so
// the bounds below are what a caller can actually rely on.
func TestBackoffGrowsWithEachAttempt(t *testing.T) {
	t.Parallel()

	tests := []struct {
		attempt      int
		nominal      time.Duration
		lower, upper time.Duration
	}{
		{attempt: 1, nominal: 2 * time.Second},
		{attempt: 2, nominal: 4 * time.Second},
		{attempt: 3, nominal: 8 * time.Second},
		{attempt: 4, nominal: 16 * time.Second},
		{attempt: 5, nominal: 30 * time.Second}, // 32s clamped to the ceiling
	}

	for _, tt := range tests {
		tt.lower = tt.nominal - tt.nominal/4
		tt.upper = tt.nominal + tt.nominal/4

		// Repeat: jitter is random, so a single sample proves very little.
		for range 200 {
			got := Backoff(tt.attempt, testBase, testMax)
			assert.GreaterOrEqual(t, got, tt.lower, "attempt %d", tt.attempt)
			assert.LessOrEqual(t, got, tt.upper, "attempt %d", tt.attempt)
		}
	}
}

// A very high delivery count must not shift the duration past the point where it wraps
// negative, which would turn a backoff into an immediate redelivery loop.
func TestBackoffStaysCappedForLargeAttemptCounts(t *testing.T) {
	t.Parallel()

	for _, attempt := range []int{10, 64, 1000, 1 << 20} {
		got := Backoff(attempt, testBase, testMax)
		assert.Positive(t, got, "attempt %d", attempt)
		assert.LessOrEqual(t, got, testMax+testMax/4, "attempt %d", attempt)
	}
}

// NumDelivered should always be at least 1, but a zero or negative must not produce a
// nonsensical delay if it ever is not.
func TestBackoffHandlesNonPositiveAttempts(t *testing.T) {
	t.Parallel()

	for _, attempt := range []int{0, -1, -100} {
		got := Backoff(attempt, testBase, testMax)
		assert.Positive(t, got)
		assert.LessOrEqual(t, got, testBase+testBase/4)
	}
}

// Two calls landing on exactly the same delay would defeat the point of jitter, which
// is to stop a batch of simultaneous failures retrying in lockstep.
func TestBackoffJitterSpreadsRetries(t *testing.T) {
	t.Parallel()

	seen := make(map[time.Duration]struct{})
	for range 100 {
		seen[Backoff(3, testBase, testMax)] = struct{}{}
	}
	assert.Greater(t, len(seen), 1, "backoff should not return a constant")
}
