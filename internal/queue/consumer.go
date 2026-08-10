package queue

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/services"
)

// Handler applies a single event. Narrow on purpose: the consumer is about delivery
// policy, and knowing nothing about the work itself is what keeps the two testable
// apart.
type Handler interface {
	Handle(ctx context.Context, event models.RebalanceEvent) error
}

// FailureRecorder persists the outcome of a failed attempt so that a caller polling
// the status endpoint can see what went wrong.
//
// These writes happen outside the processing transaction deliberately. Recording a
// failure inside the transaction that failed would roll back along with it, and the
// attempt counter would never move.
type FailureRecorder interface {
	MarkFailed(ctx context.Context, requestID, reason string, attempts int) error
	MarkDeadLetter(ctx context.Context, requestID, reason string, attempts int) error
}

// DeadLetterSink receives events we have stopped retrying.
type DeadLetterSink interface {
	Publish(ctx context.Context, letter DeadLetter) error
}

// ConsumerOptions carries the retry policy.
type ConsumerOptions struct {
	MaxAttempts int
	BaseBackoff time.Duration
	MaxBackoff  time.Duration
}

const (
	// fetchBatchSize is how many messages we pull at a time.
	//
	// Kept small on purpose. AckWait starts counting when a message is *delivered*, not
	// when the loop gets to it, so batchSize × processing time has to stay well under
	// AckWait — otherwise the tail of a batch is redelivered while it is still sitting
	// here waiting its turn. A rebalance is one transaction of a few milliseconds, so ten
	// is comfortably inside a 30s AckWait.
	fetchBatchSize = 10

	// fetchMaxWait is how long an empty queue blocks before Fetch returns nothing. It
	// bounds how long shutdown waits for the loop to notice the context is done.
	fetchMaxWait = 2 * time.Second

	// fetchErrorBackoff avoids a hot loop when the broker is unreachable.
	fetchErrorBackoff = 2 * time.Second
)

// Consumer drives the worker: it pulls messages, hands each to the Handler, and decides
// whether the result means acknowledge, retry later, or give up.
type Consumer struct {
	consumer jetstream.Consumer
	handler  Handler
	recorder FailureRecorder
	dlq      DeadLetterSink
	log      *slog.Logger
	opts     ConsumerOptions
}

func NewConsumer(
	consumer jetstream.Consumer,
	handler Handler,
	recorder FailureRecorder,
	dlq DeadLetterSink,
	log *slog.Logger,
	opts ConsumerOptions,
) *Consumer {
	return &Consumer{
		consumer: consumer,
		handler:  handler,
		recorder: recorder,
		dlq:      dlq,
		log:      log,
		opts:     opts,
	}
}

// Run pulls messages until the context is cancelled. It blocks, so the caller runs it in
// a goroutine and waits for it during shutdown.
//
// The context is only checked between batches, so a cancellation lets the batch in flight
// finish and be acknowledged rather than abandoning it to an AckWait timeout.
func (c *Consumer) Run(ctx context.Context) {
	c.log.InfoContext(ctx, "consumer started", "batch_size", fetchBatchSize)

	for {
		select {
		case <-ctx.Done():
			c.log.InfoContext(ctx, "consumer stopped")
			return
		default:
		}

		batch, err := c.consumer.Fetch(fetchBatchSize, jetstream.FetchMaxWait(fetchMaxWait))
		if err != nil {
			c.log.ErrorContext(ctx, "fetch failed", "error", err)
			sleep(ctx, fetchErrorBackoff)
			continue
		}

		for msg := range batch.Messages() {
			c.handle(ctx, msg)
		}

		// Messages() closing does not mean the batch succeeded; a mid-batch failure is
		// reported here.
		if err := batch.Error(); err != nil {
			c.log.ErrorContext(ctx, "batch ended with an error", "error", err)
		}
	}
}

// sleep waits for d, or returns early if the context is cancelled, so a backoff never
// delays shutdown.
func sleep(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func (c *Consumer) handle(ctx context.Context, msg jetstream.Msg) {
	var event models.RebalanceEvent
	if err := json.Unmarshal(msg.Data(), &event); err != nil {
		// There is no request ID to record this against, and the bytes will not parse
		// on the fourth attempt either. Terminate so it leaves the work queue instead
		// of cycling through the retry ladder.
		c.log.ErrorContext(ctx, "discarding unparseable message", "error", err)
		_ = msg.Term()
		return
	}

	// NumDelivered is JetStream's own count, which already includes redeliveries caused
	// by a crashed worker rather than by an explicit NAK. Using it means we do not need
	// to track attempts ourselves, and it stays correct across restarts.
	attempt := 1
	if meta, err := msg.Metadata(); err == nil {
		attempt = int(meta.NumDelivered)
	}

	err := c.handler.Handle(ctx, event)

	switch {
	case err == nil:
		if ackErr := msg.Ack(); ackErr != nil {
			// The work is committed; a lost ack only costs us a redelivery, which the
			// next StartProcessing will recognise as already done.
			c.log.WarnContext(ctx, "ack failed after successful processing",
				"request_id", event.RequestID, "error", ackErr)
		}

	case services.IsPermanent(err) || attempt >= c.opts.MaxAttempts:
		c.deadLetter(ctx, event, err, attempt)
		_ = msg.Term()

	default:
		if markErr := c.recorder.MarkFailed(ctx, event.RequestID, err.Error(), attempt); markErr != nil {
			c.log.WarnContext(ctx, "could not record failed attempt",
				"request_id", event.RequestID, "error", markErr)
		}

		delay := Backoff(attempt, c.opts.BaseBackoff, c.opts.MaxBackoff)
		c.log.WarnContext(ctx, "processing failed, scheduling retry",
			"request_id", event.RequestID,
			"attempt", attempt,
			"retry_in", delay,
			"error", err)

		// NakWithDelay is a message-level timer on the server; it does not block this
		// worker, which moves straight on to the next message.
		_ = msg.NakWithDelay(delay)
	}
}

// deadLetter records that we have given up, both in the database so the status endpoint
// can report it, and on the dead-letter stream so the payload is recoverable.
func (c *Consumer) deadLetter(ctx context.Context, event models.RebalanceEvent, cause error, attempt int) {
	c.log.ErrorContext(ctx, "giving up on request",
		"request_id", event.RequestID,
		"user_id", event.UserID,
		"attempt", attempt,
		"permanent", services.IsPermanent(cause),
		"error", cause)

	if err := c.recorder.MarkDeadLetter(ctx, event.RequestID, cause.Error(), attempt); err != nil {
		c.log.ErrorContext(ctx, "could not record dead letter status",
			"request_id", event.RequestID, "error", err)
	}

	if err := c.dlq.Publish(ctx, DeadLetter{
		Event:    event,
		Reason:   cause.Error(),
		Attempts: attempt,
	}); err != nil {
		c.log.ErrorContext(ctx, "could not publish to dead-letter stream",
			"request_id", event.RequestID, "error", err)
	}
}
