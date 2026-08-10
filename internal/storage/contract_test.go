package storage_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/storage"
)

// inTx runs fn inside a transaction, committing if it succeeds. Test-only sugar over
// Begin/Commit so each case can focus on the operations rather than the boilerplate.
// It takes no *testing.T because some cases call it from a goroutine.
func inTx(store storage.Store, fn func(tx storage.Tx) error) error {
	ctx := context.Background()

	tx, err := store.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// runStoreContract is the behaviour every Store implementation has to exhibit.
//
// The same suite runs against the in-memory store and, when a test database is available,
// against Postgres. That is what keeps the fake honest: if the two ever disagree, the
// tests that rely on the fake stop meaning anything.
func runStoreContract(t *testing.T, newStore func(t *testing.T) storage.Store) {
	ctx := context.Background()

	newPortfolio := func(userID string) *models.Portfolio {
		return &models.Portfolio{
			UserID:           userID,
			TargetAllocation: models.AllocationMap{"stocks": 60, "bonds": 30, "gold": 10},
		}
	}

	newRequest := func(requestID, userID string) *models.RebalanceRequest {
		return &models.RebalanceRequest{
			RequestID:          requestID,
			UserID:             userID,
			ObservedAllocation: models.AllocationMap{"stocks": 70, "bonds": 20, "gold": 10},
			ObservedAt:         time.Now().UTC(),
			Status:             models.StatusQueued,
		}
	}

	t.Run("portfolio round trips", func(t *testing.T) {
		store := newStore(t)
		require.NoError(t, store.CreatePortfolio(ctx, newPortfolio("u1")))

		got, err := store.GetPortfolio(ctx, "u1")
		require.NoError(t, err)
		assert.Equal(t, "u1", got.UserID)
		assert.InDelta(t, 60.0, got.TargetAllocation["stocks"], 1e-9)
		assert.Nil(t, got.AppliedEventAt, "a fresh portfolio has applied nothing yet")
	})

	t.Run("duplicate portfolio conflicts", func(t *testing.T) {
		store := newStore(t)
		require.NoError(t, store.CreatePortfolio(ctx, newPortfolio("u1")))
		assert.ErrorIs(t, store.CreatePortfolio(ctx, newPortfolio("u1")), storage.ErrConflict)
	})

	t.Run("unknown portfolio is not found", func(t *testing.T) {
		store := newStore(t)
		_, err := store.GetPortfolio(ctx, "ghost")
		assert.ErrorIs(t, err, storage.ErrNotFound)
	})

	// This is what makes a repeated Idempotency-Key detectable.
	t.Run("duplicate request conflicts", func(t *testing.T) {
		store := newStore(t)
		require.NoError(t, store.CreatePortfolio(ctx, newPortfolio("u1")))
		require.NoError(t, store.CreateRequest(ctx, newRequest("r1", "u1")))

		assert.ErrorIs(t, store.CreateRequest(ctx, newRequest("r1", "u1")), storage.ErrConflict)
	})

	t.Run("a request can only be started once", func(t *testing.T) {
		store := newStore(t)
		require.NoError(t, store.CreatePortfolio(ctx, newPortfolio("u1")))
		require.NoError(t, store.CreateRequest(ctx, newRequest("r1", "u1")))

		require.NoError(t, inTx(store, func(tx storage.Tx) error {
			started, err := tx.StartProcessing(ctx, "r1")
			require.NoError(t, err)
			assert.Equal(t, models.StatusProcessing, started.Status)
			assert.Equal(t, 1, started.Attempts)
			return nil
		}))

		// A second worker arriving on a duplicate delivery must find nothing to do.
		require.NoError(t, inTx(store, func(tx storage.Tx) error {
			_, err := tx.StartProcessing(ctx, "r1")
			assert.ErrorIs(t, err, storage.ErrAlreadyStarted)
			return nil
		}))
	})

	// 'failed' has to stay startable, or a retry would come back to a terminal-looking
	// status and be dropped without doing the work.
	t.Run("a failed request can be started again", func(t *testing.T) {
		store := newStore(t)
		require.NoError(t, store.CreatePortfolio(ctx, newPortfolio("u1")))
		require.NoError(t, store.CreateRequest(ctx, newRequest("r1", "u1")))
		require.NoError(t, store.MarkFailed(ctx, "r1", "database went away", 1))

		require.NoError(t, inTx(store, func(tx storage.Tx) error {
			_, err := tx.StartProcessing(ctx, "r1")
			return err
		}))
	})

	t.Run("a completed request cannot be started again or downgraded", func(t *testing.T) {
		store := newStore(t)
		require.NoError(t, store.CreatePortfolio(ctx, newPortfolio("u1")))
		require.NoError(t, store.CreateRequest(ctx, newRequest("r1", "u1")))

		require.NoError(t, inTx(store, func(tx storage.Tx) error {
			if _, err := tx.StartProcessing(ctx, "r1"); err != nil {
				return err
			}
			return tx.CompleteRequest(ctx, "r1")
		}))

		require.NoError(t, inTx(store, func(tx storage.Tx) error {
			_, err := tx.StartProcessing(ctx, "r1")
			assert.ErrorIs(t, err, storage.ErrAlreadyStarted)
			return nil
		}))

		// A late failure report must not drag a finished request backwards.
		assert.Error(t, store.MarkFailed(ctx, "r1", "too late", 3))
		got, err := store.GetRequest(ctx, "r1")
		require.NoError(t, err)
		assert.Equal(t, models.StatusCompleted, got.Status)
	})

	// The unique constraint on (request_id, asset) is the idempotency guarantee.
	t.Run("inserting the same transactions twice writes them once", func(t *testing.T) {
		store := newStore(t)
		require.NoError(t, store.CreatePortfolio(ctx, newPortfolio("u1")))
		require.NoError(t, store.CreateRequest(ctx, newRequest("r1", "u1")))

		trades := []models.RebalanceTransaction{
			{RequestID: "r1", UserID: "u1", Action: models.ActionSell, Asset: "stocks", RebalancePercent: 10},
			{RequestID: "r1", UserID: "u1", Action: models.ActionBuy, Asset: "bonds", RebalancePercent: 10},
		}

		for range 2 {
			require.NoError(t, inTx(store, func(tx storage.Tx) error {
				return tx.InsertTransactions(ctx, trades)
			}))
		}

		stored, err := store.ListTransactions(ctx, "r1")
		require.NoError(t, err)
		require.Len(t, stored, 2)
		assert.Equal(t, "bonds", stored[0].Asset, "results are ordered by asset")
		assert.Equal(t, "stocks", stored[1].Asset)
	})

	t.Run("a failed transaction leaves nothing behind", func(t *testing.T) {
		store := newStore(t)
		require.NoError(t, store.CreatePortfolio(ctx, newPortfolio("u1")))
		require.NoError(t, store.CreateRequest(ctx, newRequest("r1", "u1")))

		err := inTx(store, func(tx storage.Tx) error {
			if _, err := tx.StartProcessing(ctx, "r1"); err != nil {
				return err
			}
			if err := tx.InsertTransactions(ctx, []models.RebalanceTransaction{
				{RequestID: "r1", UserID: "u1", Action: models.ActionSell, Asset: "stocks", RebalancePercent: 10},
			}); err != nil {
				return err
			}
			return assert.AnError // something blows up after the writes
		})
		require.ErrorIs(t, err, assert.AnError)

		stored, err := store.ListTransactions(ctx, "r1")
		require.NoError(t, err)
		assert.Empty(t, stored, "the rollback must have taken the trades with it")

		got, err := store.GetRequest(ctx, "r1")
		require.NoError(t, err)
		assert.Equal(t, models.StatusQueued, got.Status, "and the status change too")
	})

	t.Run("locking an unknown portfolio is not found", func(t *testing.T) {
		store := newStore(t)
		require.NoError(t, inTx(store, func(tx storage.Tx) error {
			_, err := tx.LockPortfolio(ctx, "ghost")
			assert.ErrorIs(t, err, storage.ErrNotFound)
			return nil
		}))
	})

	// The whole per-user serialisation guarantee rests on this. A JetStream work queue
	// hands any message to any worker, so without the row lock two workers could read the
	// same portfolio, both compute, and both write.
	//
	// The second transaction must block until the first commits, and must then observe
	// what the first wrote.
	t.Run("a portfolio lock serialises concurrent transactions", func(t *testing.T) {
		store := newStore(t)
		require.NoError(t, store.CreatePortfolio(ctx, newPortfolio("u1")))

		firstApplied := time.Now().UTC().Truncate(time.Millisecond)
		locked := make(chan struct{})
		var secondSaw *time.Time

		var wg sync.WaitGroup
		wg.Add(2)

		// Takes the lock, holds it, and only then writes.
		go func() {
			defer wg.Done()
			assert.NoError(t, inTx(store, func(tx storage.Tx) error {
				if _, err := tx.LockPortfolio(ctx, "u1"); err != nil {
					return err
				}
				close(locked)
				time.Sleep(150 * time.Millisecond)
				return tx.SetAppliedEventAt(ctx, "u1", firstApplied)
			}))
		}()

		// Arrives while the lock is held.
		go func() {
			defer wg.Done()
			<-locked
			time.Sleep(20 * time.Millisecond)
			assert.NoError(t, inTx(store, func(tx storage.Tx) error {
				portfolio, err := tx.LockPortfolio(ctx, "u1")
				if err != nil {
					return err
				}
				secondSaw = portfolio.AppliedEventAt
				return nil
			}))
		}()

		wg.Wait()

		require.NotNil(t, secondSaw,
			"the second transaction read the portfolio before the first committed")
		assert.WithinDuration(t, firstApplied, *secondSaw, time.Millisecond)
	})

	t.Run("applied_event_at is recorded", func(t *testing.T) {
		store := newStore(t)
		require.NoError(t, store.CreatePortfolio(ctx, newPortfolio("u1")))

		observedAt := time.Now().UTC().Truncate(time.Millisecond)
		require.NoError(t, inTx(store, func(tx storage.Tx) error {
			return tx.SetAppliedEventAt(ctx, "u1", observedAt)
		}))

		got, err := store.GetPortfolio(ctx, "u1")
		require.NoError(t, err)
		require.NotNil(t, got.AppliedEventAt)
		assert.WithinDuration(t, observedAt, *got.AppliedEventAt, time.Millisecond)
	})

	t.Run("stale queued requests are found, fresh and started ones are not", func(t *testing.T) {
		store := newStore(t)
		require.NoError(t, store.CreatePortfolio(ctx, newPortfolio("u1")))
		require.NoError(t, store.CreateRequest(ctx, newRequest("r-old", "u1")))
		require.NoError(t, store.CreateRequest(ctx, newRequest("r-started", "u1")))

		require.NoError(t, inTx(store, func(tx storage.Tx) error {
			_, err := tx.StartProcessing(ctx, "r-started")
			return err
		}))

		// A negative threshold puts the cutoff in the future, which makes everything
		// count as stale without the test having to wait.
		stale, err := store.FindStaleQueued(ctx, -time.Minute, 10)
		require.NoError(t, err)

		ids := make([]string, 0, len(stale))
		for _, req := range stale {
			ids = append(ids, req.RequestID)
		}
		assert.Equal(t, []string{"r-old"}, ids,
			"only 'queued' means a message is still owed")
	})

	t.Run("dead letter is terminal", func(t *testing.T) {
		store := newStore(t)
		require.NoError(t, store.CreatePortfolio(ctx, newPortfolio("u1")))
		require.NoError(t, store.CreateRequest(ctx, newRequest("r1", "u1")))
		require.NoError(t, store.MarkDeadLetter(ctx, "r1", "gave up", 5))

		got, err := store.GetRequest(ctx, "r1")
		require.NoError(t, err)
		assert.Equal(t, models.StatusDeadLetter, got.Status)
		assert.Equal(t, "gave up", got.FailureReason)
		assert.Equal(t, 5, got.Attempts)

		require.NoError(t, inTx(store, func(tx storage.Tx) error {
			_, err := tx.StartProcessing(ctx, "r1")
			assert.ErrorIs(t, err, storage.ErrAlreadyStarted)
			return nil
		}))
	})
}

func TestMemoryStore(t *testing.T) {
	runStoreContract(t, func(*testing.T) storage.Store {
		return storage.NewMemory()
	})
}
