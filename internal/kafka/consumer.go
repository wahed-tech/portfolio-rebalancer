package kafka

import (
	"context"
	"errors"
	"log"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

// readBackoff keeps a broken broker connection from spinning the CPU.
const readBackoff = time.Second

// Retry pacing. The budget is a wall-clock window rather than an attempt count
// because the failure being ridden out is usually a dependency restarting, and
// a handful of sub-second attempts would expire long before it comes back.
//
// These are variables so tests can shrink them instead of sleeping for minutes.
var (
	baseBackoff = time.Second
	maxBackoff  = 15 * time.Second
	retryBudget = 2 * time.Minute
)

// RunConsumer processes messages until ctx is cancelled. It blocks, so callers
// run it in a goroutine.
//
// Offsets are committed only after a message has been handled or parked in the
// dead-letter topic. A crash mid-processing therefore redelivers rather than
// silently dropping the event, which is safe because handling is idempotent.
func RunConsumer(ctx context.Context, broker, topic, groupID string, handle func(context.Context, []byte) error) error {
	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers: []string{broker},
		Topic:   topic,
		// A consumer group, not a hardcoded partition: partitions are shared out
		// across however many API instances are running, and each instance
		// resumes from the group's committed offsets instead of replaying the
		// topic from the beginning on every restart.
		GroupID:  groupID,
		MinBytes: 1,
		MaxBytes: 10e6,
	})
	defer reader.Close()

	log.Printf("kafka consumer started (topic=%s group=%s)", topic, groupID)

	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Println("kafka consumer stopped")
				return nil
			}
			log.Printf("kafka read error: %v", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(readBackoff):
			}
			continue
		}

		if !process(ctx, msg, handle, publishDLQ) {
			// Could not process and could not park it either: leave the offset
			// uncommitted so the message comes back.
			continue
		}

		if err := reader.CommitMessages(ctx, msg); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			log.Printf("kafka commit error (offset %d): %v", msg.Offset, err)
		}
	}
}

// process runs the handler, retrying transient failures with exponential
// backoff until the budget runs out, then parking the message on the
// dead-letter topic. It reports whether the message's offset may be committed.
//
// Retrying here deliberately holds up the rest of the partition. Messages are
// keyed by user, so the messages behind this one are for the same user and must
// not overtake it, and a failure that is worth retrying at all is usually a
// dependency being down for everyone anyway.
//
// park is publishDLQ in production; taking it as an argument is what lets the
// retry logic be tested without a live broker.
func process(ctx context.Context, msg kafkago.Message, handle func(context.Context, []byte) error, park func(context.Context, kafkago.Message, string) error) bool {
	start := time.Now()
	backoff := baseBackoff

	var err error
	for attempt := 1; ; attempt++ {
		if err = handle(ctx, msg.Value); err == nil {
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		// Retrying a malformed payload or an unknown user just wastes time.
		if errors.Is(err, ErrPermanent) {
			break
		}
		if elapsed := time.Since(start); elapsed >= retryBudget {
			log.Printf("giving up on message (offset %d) after %d attempts over %s", msg.Offset, attempt, elapsed.Round(time.Second))
			break
		}

		log.Printf("rebalance attempt %d failed, retrying in %s: %v", attempt, backoff, err)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(backoff):
		}
		if backoff *= 2; backoff > maxBackoff {
			backoff = maxBackoff
		}
	}

	log.Printf("sending message (offset %d) to dlq: %v", msg.Offset, err)
	if dlqErr := park(ctx, msg, err.Error()); dlqErr != nil {
		log.Printf("dlq publish failed, message will be redelivered: %v", dlqErr)
		return false
	}
	return true
}
