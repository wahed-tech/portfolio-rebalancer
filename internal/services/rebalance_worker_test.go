package services

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/storage"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// seedPortfolio registers the target allocation from the assignment's worked example.
func seedPortfolio(t *testing.T, store storage.Store, userID string) {
	t.Helper()
	require.NoError(t, store.CreatePortfolio(context.Background(), &models.Portfolio{
		UserID:           userID,
		TargetAllocation: models.AllocationMap{"stocks": 60, "bonds": 30, "gold": 10},
	}))
}

// seedRequest queues an observation of the portfolio having drifted.
func seedRequest(t *testing.T, store storage.Store, requestID, userID string, observedAt time.Time) models.RebalanceEvent {
	t.Helper()
	req := &models.RebalanceRequest{
		RequestID:          requestID,
		UserID:             userID,
		ObservedAllocation: models.AllocationMap{"stocks": 70, "bonds": 20, "gold": 10},
		ObservedAt:         observedAt,
		Status:             models.StatusQueued,
	}
	require.NoError(t, store.CreateRequest(context.Background(), req))
	return models.EventFromRequest(req)
}

func TestRebalanceWorkerAppliesRebalance(t *testing.T) {
	ctx := context.Background()
	store := storage.NewMemory()
	seedPortfolio(t, store, "1")
	event := seedRequest(t, store, "req-1", "1", time.Now())

	require.NoError(t, NewRebalanceWorker(store, testLogger()).Handle(ctx, event))

	transactions, err := store.ListTransactions(ctx, "req-1")
	require.NoError(t, err)
	require.Len(t, transactions, 2)

	// Sorted by asset, so bonds comes before stocks.
	assert.Equal(t, models.ActionBuy, transactions[0].Action)
	assert.Equal(t, "bonds", transactions[0].Asset)
	assert.InDelta(t, 10.0, transactions[0].RebalancePercent, 1e-9)

	assert.Equal(t, models.ActionSell, transactions[1].Action)
	assert.Equal(t, "stocks", transactions[1].Asset)
	assert.InDelta(t, 10.0, transactions[1].RebalancePercent, 1e-9)

	request, err := store.GetRequest(ctx, "req-1")
	require.NoError(t, err)
	assert.Equal(t, models.StatusCompleted, request.Status)
}

// Delivery is at-least-once, so this is the property the whole design rests on: a
// message processed twice must not produce a second set of trades.
func TestRebalanceWorkerIsIdempotentAcrossRedelivery(t *testing.T) {
	ctx := context.Background()
	store := storage.NewMemory()
	seedPortfolio(t, store, "1")
	event := seedRequest(t, store, "req-1", "1", time.Now())

	worker := NewRebalanceWorker(store, testLogger())
	require.NoError(t, worker.Handle(ctx, event))

	// Second delivery of the identical message.
	require.NoError(t, worker.Handle(ctx, event))

	transactions, err := store.ListTransactions(ctx, "req-1")
	require.NoError(t, err)
	assert.Len(t, transactions, 2, "a redelivered message must not double the trades")
}

// StartProcessing is what makes a duplicate delivery cheap: it matches nothing, so the
// worker does no work at all rather than repeating it and relying on the write to dedupe.
func TestRebalanceWorkerSkipsRequestInTerminalState(t *testing.T) {
	ctx := context.Background()
	store := storage.NewMemory()
	seedPortfolio(t, store, "1")
	event := seedRequest(t, store, "req-1", "1", time.Now())

	require.NoError(t, store.MarkDeadLetter(ctx, "req-1", "gave up earlier", 5))

	require.NoError(t, NewRebalanceWorker(store, testLogger()).Handle(ctx, event))

	transactions, err := store.ListTransactions(ctx, "req-1")
	require.NoError(t, err)
	assert.Empty(t, transactions)

	request, err := store.GetRequest(ctx, "req-1")
	require.NoError(t, err)
	assert.Equal(t, models.StatusDeadLetter, request.Status, "a terminal status must stay put")
}

// A request whose previous attempt failed has to be startable again.
//
// This is the subtle bug it guards against: if 'failed' were treated as terminal, the
// retry would come back, read a terminal-looking status, and be acknowledged away having
// done nothing — one real attempt despite a configured budget of five.
func TestRebalanceWorkerRetriesAFailedRequest(t *testing.T) {
	ctx := context.Background()
	store := storage.NewMemory()
	seedPortfolio(t, store, "1")
	event := seedRequest(t, store, "req-1", "1", time.Now())

	// A previous attempt failed and the consumer recorded it.
	require.NoError(t, store.MarkFailed(ctx, "req-1", "connection reset", 1))

	// The next delivery must pick the work back up.
	require.NoError(t, NewRebalanceWorker(store, testLogger()).Handle(ctx, event))

	transactions, err := store.ListTransactions(ctx, "req-1")
	require.NoError(t, err)
	assert.Len(t, transactions, 2)

	request, err := store.GetRequest(ctx, "req-1")
	require.NoError(t, err)
	assert.Equal(t, models.StatusCompleted, request.Status)
}

func TestRebalanceWorkerDeadLettersUnknownUser(t *testing.T) {
	ctx := context.Background()
	store := storage.NewMemory()

	// A request whose user has no portfolio. Retrying will never conjure one up.
	require.NoError(t, store.CreateRequest(ctx, &models.RebalanceRequest{
		RequestID:          "req-1",
		UserID:             "ghost",
		ObservedAllocation: models.AllocationMap{"stocks": 100},
		ObservedAt:         time.Now(),
		Status:             models.StatusQueued,
	}))

	err := NewRebalanceWorker(store, testLogger()).Handle(ctx, models.RebalanceEvent{
		RequestID:  "req-1",
		UserID:     "ghost",
		Allocation: models.AllocationMap{"stocks": 100},
		ObservedAt: time.Now(),
	})

	require.Error(t, err)
	assert.True(t, IsPermanent(err), "an unknown user must not consume the retry budget")
}

func TestRebalanceWorkerRejectsInvalidAllocationPermanently(t *testing.T) {
	err := NewRebalanceWorker(storage.NewMemory(), testLogger()).Handle(context.Background(),
		models.RebalanceEvent{
			RequestID:  "req-1",
			UserID:     "1",
			Allocation: models.AllocationMap{"stocks": 60, "bonds": 30}, // sums to 90
			ObservedAt: time.Now(),
		})

	require.Error(t, err)
	assert.True(t, IsPermanent(err), "a malformed payload will not become valid on retry")
}

// Retries can reorder events, and a rebalance is an absolute snapshot rather than a
// delta, so an observation older than the one already applied has to be discarded.
func TestRebalanceWorkerSkipsSupersededObservation(t *testing.T) {
	ctx := context.Background()
	store := storage.NewMemory()
	seedPortfolio(t, store, "1")

	now := time.Now()
	fresh := seedRequest(t, store, "req-fresh", "1", now)
	stale := seedRequest(t, store, "req-stale", "1", now.Add(-time.Hour))

	worker := NewRebalanceWorker(store, testLogger())
	require.NoError(t, worker.Handle(ctx, fresh))
	require.NoError(t, worker.Handle(ctx, stale))

	staleTransactions, err := store.ListTransactions(ctx, "req-stale")
	require.NoError(t, err)
	assert.Empty(t, staleTransactions, "a superseded observation must not be traded on")

	request, err := store.GetRequest(ctx, "req-stale")
	require.NoError(t, err)
	assert.Equal(t, models.StatusCompleted, request.Status,
		"skipped is still done — every request has to reach a terminal state")
}
