package services

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/storage"
	"portfolio-rebalancer/internal/validate"
)

// RebalanceWorker is the processing half of the system, the counterpart to
// RebalanceService: the service records an update, the worker applies it.
//
// It is the only place that writes trades.
type RebalanceWorker struct {
	store storage.Store
	log   *slog.Logger
}

func NewRebalanceWorker(store storage.Store, log *slog.Logger) *RebalanceWorker {
	return &RebalanceWorker{store: store, log: log}
}

// Handle applies one event from the queue.
//
// Everything happens in a single transaction: the status change, the trades and the
// status commit together, so they can never end up disagreeing. Trades written while the
// request still showed as in progress would leave a caller polling forever and a
// redelivery writing the trades a second time.
//
// A returned PermanentError means do not retry; any other error is retriable.
func (w *RebalanceWorker) Handle(ctx context.Context, event models.RebalanceEvent) error {
	// Checked before touching the database: an allocation that does not add up will not
	// add up on the fourth attempt either, so it must not consume the retry budget.
	if err := validate.Allocation(event.Allocation); err != nil {
		return Permanent(fmt.Errorf("invalid allocation in event: %w", err))
	}

	tx, err := w.store.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	request, err := tx.StartProcessing(ctx, event.RequestID)
	if errors.Is(err, storage.ErrAlreadyStarted) {
		// Already done, dead-lettered, or picked up by another worker. A duplicate delivery
		// lands here and should simply be acknowledged.
		w.log.DebugContext(ctx, "request already started elsewhere, skipping", "request_id", event.RequestID)
		return nil
	}
	if err != nil {
		return err
	}

	// Holds the portfolio row until this transaction ends. A NATS work queue gives no
	// per-user affinity, so this lock is what stops two workers rebalancing one user at
	// the same time.
	portfolio, err := tx.LockPortfolio(ctx, request.UserID)
	if errors.Is(err, storage.ErrNotFound) {
		return Permanent(fmt.Errorf("no portfolio for user %q", request.UserID))
	}
	if err != nil {
		return err
	}

	// Retries and redeliveries can reorder events. A rebalance is a snapshot of where the
	// portfolio is, not a delta, so acting on an observation older than the one already
	// applied would trade against out-of-date information.
	if request.IsNewerThan(portfolio.AppliedEventAt) {
		trades := CalculateRebalance(
			request.UserID,
			request.RequestID,
			portfolio.TargetAllocation,
			request.ObservedAllocation,
		)

		if err := tx.InsertTransactions(ctx, trades); err != nil {
			return err
		}
		if err := tx.SetAppliedEventAt(ctx, request.UserID, request.ObservedAt); err != nil {
			return err
		}

		w.log.InfoContext(ctx, "rebalance completed",
			"request_id", request.RequestID, "user_id", request.UserID, "trades", len(trades))
	} else {
		w.log.InfoContext(ctx, "observation is older than the one already applied, skipping",
			"request_id", request.RequestID,
			"observed_at", request.ObservedAt,
			"applied_event_at", portfolio.AppliedEventAt)
	}

	// Either way the request is finished: a superseded observation is still a decision,
	// and every request has to reach a terminal state or a caller polls forever.
	if err := tx.CompleteRequest(ctx, request.RequestID); err != nil {
		return err
	}

	return tx.Commit(ctx)
}
