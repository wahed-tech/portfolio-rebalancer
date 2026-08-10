// Package storage owns everything that touches the database.
package storage

import (
	"context"
	"errors"
	"time"

	"portfolio-rebalancer/internal/models"
)

var (
	ErrNotFound = errors.New("not found")

	// ErrConflict is how a repeated Idempotency-Key is detected, so on the ingest path
	// it is an expected outcome rather than a failure.
	ErrConflict = errors.New("already exists")

	// ErrAlreadyStarted means someone else has the request, or it is already finished.
	// The right response is to acknowledge the message and do nothing.
	ErrAlreadyStarted = errors.New("request has already been started")
)

type Store interface {
	Migrate(ctx context.Context) error
	Ping(ctx context.Context) error
	Close()

	CreatePortfolio(ctx context.Context, p *models.Portfolio) error
	GetPortfolio(ctx context.Context, userID string) (*models.Portfolio, error)

	CreateRequest(ctx context.Context, req *models.RebalanceRequest) error
	GetRequest(ctx context.Context, requestID string) (*models.RebalanceRequest, error)
	ListTransactions(ctx context.Context, requestID string) ([]models.RebalanceTransaction, error)

	// MarkFailed moves the request to 'failed', which can deliberately still be started again so
	// the next delivery can pick the work back up.
	MarkFailed(ctx context.Context, requestID, reason string, attempts int) error

	MarkDeadLetter(ctx context.Context, requestID, reason string, attempts int) error

	// FindStaleQueued returns requests still sitting in 'queued' after olderThan, meaning
	// their message never reached the broker. The recovery sweep republishes these.
	FindStaleQueued(ctx context.Context, olderThan time.Duration, limit int) ([]models.RebalanceRequest, error)

	// Begin starts a transaction. Callers must always `defer tx.Rollback(ctx)`; rolling
	// back after a successful commit is a no-op.
	Begin(ctx context.Context) (Tx, error)
}

// Tx holds the operations that make up one rebalance. They live here rather than on Store
// because they only make sense together: the start, the trades and the completed status
// share a commit boundary, which is what stops them ever disagreeing.
type Tx interface {
	// StartProcessing moves a request from 'queued' or 'failed' into 'processing' in a
	// single conditional UPDATE, so two concurrent workers cannot both win.
	// Returns ErrAlreadyStarted when no row matched.
	StartProcessing(ctx context.Context, requestID string) (*models.RebalanceRequest, error)

	// LockPortfolio holds a row lock until the transaction ends. A NATS work queue hands
	// any message to any worker, so this is where per-user serialisation comes from.
	LockPortfolio(ctx context.Context, userID string) (*models.Portfolio, error)

	// InsertTransactions writes the trades, ignoring any that already exist.
	InsertTransactions(ctx context.Context, txns []models.RebalanceTransaction) error

	SetAppliedEventAt(ctx context.Context, userID string, observedAt time.Time) error
	CompleteRequest(ctx context.Context, requestID string) error

	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}
