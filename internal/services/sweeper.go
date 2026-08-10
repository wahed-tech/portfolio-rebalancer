package services

import (
	"context"
	"log/slog"
	"time"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/storage"
)

// Sweeper closes the gap between committing a request and publishing its message.
//
// Those two things happen against different systems and cannot share a transaction, so
// a crash in between would otherwise leave a request that nothing will ever process and
// a caller polling a status that will never change.
//
// The fix does not need a separate outbox table: a row still sitting in 'queued' long
// after it was created *is* the record that a message is owed. This is the outbox
// pattern with the request table playing the outbox role — cheaper by a table and a
// relay, at the cost of recovering in tens of seconds rather than milliseconds, which
// for a market-data feed is not a meaningful difference.
type Sweeper struct {
	store     storage.Store
	publisher Publisher
	log       *slog.Logger

	// olderThan is how long a request may sit in 'queued' before we assume its publish
	// was lost. On the happy path a worker picks it up within a second, so anything still
	// queued well past that is genuinely stuck.
	olderThan time.Duration
	batchSize int
}

func NewSweeper(
	store storage.Store,
	publisher Publisher,
	log *slog.Logger,
	olderThan time.Duration,
	batchSize int,
) *Sweeper {
	return &Sweeper{
		store:     store,
		publisher: publisher,
		log:       log,
		olderThan: olderThan,
		batchSize: batchSize,
	}
}

// Run sweeps on a ticker until the context is cancelled.
func (s *Sweeper) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	s.log.InfoContext(ctx, "recovery sweep started",
		"interval", interval, "older_than", s.olderThan)

	for {
		select {
		case <-ctx.Done():
			s.log.InfoContext(ctx, "recovery sweep stopped")
			return
		case <-ticker.C:
			if _, err := s.SweepOnce(ctx); err != nil {
				// Sweeping is best effort by design: the next tick tries again, so a
				// transient failure here needs logging rather than escalation.
				s.log.ErrorContext(ctx, "recovery sweep failed", "error", err)
			}
		}
	}
}

// SweepOnce re-publishes every request whose message appears to have been lost, and
// reports how many it republished.
func (s *Sweeper) SweepOnce(ctx context.Context) (int, error) {
	stale, err := s.store.FindStaleQueued(ctx, s.olderThan, s.batchSize)
	if err != nil {
		return 0, err
	}

	republished := 0
	for i := range stale {
		request := stale[i]

		// Re-publishing blind is safe. The publisher sets a message ID, so JetStream
		// drops a duplicate at the broker; and even if two copies did arrive, the
		// conditional update in StartProcessing means only one of them does any work.
		if err := s.publisher.Publish(ctx, models.EventFromRequest(&request)); err != nil {
			s.log.WarnContext(ctx, "could not republish stale request",
				"request_id", request.RequestID, "error", err)
			continue
		}

		republished++
		s.log.InfoContext(ctx, "republished stale request",
			"request_id", request.RequestID,
			"user_id", request.UserID,
			"queued_since", request.CreatedAt)
	}

	return republished, nil
}
