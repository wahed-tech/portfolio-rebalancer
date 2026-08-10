package kafka

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

// captureDLQ returns a dead-letter publisher that records its calls, and
// shrinks the retry pacing so tests do not sleep for minutes.
func captureDLQ(t *testing.T, publishErr error) (park func(context.Context, kafkago.Message, string) error, reasons *[]string) {
	t.Helper()

	origBase, origMax, origBudget := baseBackoff, maxBackoff, retryBudget
	t.Cleanup(func() {
		baseBackoff, maxBackoff, retryBudget = origBase, origMax, origBudget
	})

	baseBackoff = time.Millisecond
	maxBackoff = 2 * time.Millisecond
	retryBudget = 20 * time.Millisecond

	var got []string
	return func(_ context.Context, _ kafkago.Message, reason string) error {
		got = append(got, reason)
		return publishErr
	}, &got
}

func TestProcessCommitsOnSuccess(t *testing.T) {
	park, dlq := captureDLQ(t, nil)

	calls := 0
	ok := process(context.Background(), kafkago.Message{}, func(context.Context, []byte) error {
		calls++
		return nil
	}, park)

	if !ok {
		t.Error("process() = false, want true so the offset is committed")
	}
	if calls != 1 {
		t.Errorf("handler called %d times, want 1", calls)
	}
	if len(*dlq) != 0 {
		t.Errorf("message was dead-lettered: %v", *dlq)
	}
}

// A transient failure should be retried, and a message that recovers must not
// end up in the dead-letter topic.
func TestProcessRetriesTransientFailures(t *testing.T) {
	park, dlq := captureDLQ(t, nil)

	calls := 0
	ok := process(context.Background(), kafkago.Message{}, func(context.Context, []byte) error {
		calls++
		if calls < 3 {
			return errors.New("elasticsearch is down")
		}
		return nil
	}, park)

	if !ok {
		t.Error("process() = false, want true after the retry succeeded")
	}
	if calls != 3 {
		t.Errorf("handler called %d times, want 3", calls)
	}
	if len(*dlq) != 0 {
		t.Errorf("recovered message was dead-lettered: %v", *dlq)
	}
}

// A dependency that never comes back must not block the partition forever: the
// message is parked once the retry budget is spent.
func TestProcessDeadLettersAfterRetryBudget(t *testing.T) {
	park, dlq := captureDLQ(t, nil)

	calls := 0
	start := time.Now()
	ok := process(context.Background(), kafkago.Message{}, func(context.Context, []byte) error {
		calls++
		return errors.New("still down")
	}, park)

	if !ok {
		t.Error("process() = false, want true once the message is parked")
	}
	if calls < 2 {
		t.Errorf("handler called %d times, want it retried before giving up", calls)
	}
	if elapsed := time.Since(start); elapsed < retryBudget {
		t.Errorf("gave up after %s, want it to keep trying for at least the %s budget", elapsed, retryBudget)
	}
	if len(*dlq) != 1 {
		t.Fatalf("dlq publishes = %d, want 1", len(*dlq))
	}
}

// Retrying a payload that can never succeed just burns time and log space.
func TestProcessDoesNotRetryPermanentFailures(t *testing.T) {
	park, dlq := captureDLQ(t, nil)

	calls := 0
	ok := process(context.Background(), kafkago.Message{}, func(context.Context, []byte) error {
		calls++
		return fmt.Errorf("%w: no such user", ErrPermanent)
	}, park)

	if !ok {
		t.Error("process() = false, want true once the message is parked")
	}
	if calls != 1 {
		t.Errorf("handler called %d times, want 1", calls)
	}
	if len(*dlq) != 1 {
		t.Errorf("dlq publishes = %d, want 1", len(*dlq))
	}
}

// If the message can be neither processed nor parked, the offset must stay
// uncommitted so the broker redelivers it instead of dropping it.
func TestProcessKeepsMessageWhenDLQFails(t *testing.T) {
	park, _ := captureDLQ(t, errors.New("dlq unreachable"))

	ok := process(context.Background(), kafkago.Message{}, func(context.Context, []byte) error {
		return fmt.Errorf("%w: malformed", ErrPermanent)
	}, park)

	if ok {
		t.Error("process() = true, want false so the message is redelivered")
	}
}

func TestProcessStopsOnContextCancellation(t *testing.T) {
	park, _ := captureDLQ(t, nil)

	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	ok := process(ctx, kafkago.Message{}, func(context.Context, []byte) error {
		calls++
		cancel()
		return errors.New("shutting down mid-retry")
	}, park)

	if ok {
		t.Error("process() = true, want false so the message is redelivered after restart")
	}
	if calls != 1 {
		t.Errorf("handler called %d times after cancellation, want 1", calls)
	}
}
