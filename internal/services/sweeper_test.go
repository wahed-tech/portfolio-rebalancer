package services

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/storage"
)

// newSweepFixture builds a store whose clock is fixed, so requests can be created at a
// chosen age without the test having to sleep.
func newSweepFixture(t *testing.T, clock *time.Time) (storage.Store, *fakePublisher, *Sweeper) {
	t.Helper()

	store := storage.NewMemoryWithClock(func() time.Time { return *clock })
	publisher := &fakePublisher{}
	sweeper := NewSweeper(store, publisher, testLogger(), 30*time.Second, 100)

	require.NoError(t, store.CreatePortfolio(context.Background(), &models.Portfolio{
		UserID:           "1",
		TargetAllocation: models.AllocationMap{"stocks": 60, "bonds": 30, "gold": 10},
	}))

	return store, publisher, sweeper
}

func queueRequest(t *testing.T, store storage.Store, requestID string) {
	t.Helper()
	require.NoError(t, store.CreateRequest(context.Background(), &models.RebalanceRequest{
		RequestID:          requestID,
		UserID:             "1",
		ObservedAllocation: models.AllocationMap{"stocks": 70, "bonds": 20, "gold": 10},
		ObservedAt:         time.Now(),
		Status:             models.StatusQueued,
	}))
}

// This is the failure the sweep exists for: the row committed, the publish did not
// happen, and without the sweep nothing would ever process it.
func TestSweeperRepublishesStaleQueuedRequests(t *testing.T) {
	ctx := context.Background()
	clock := time.Now()
	store, publisher, sweeper := newSweepFixture(t, &clock)

	queueRequest(t, store, "req-stuck")

	// Move the clock past the staleness threshold.
	clock = clock.Add(time.Minute)

	republished, err := sweeper.SweepOnce(ctx)
	require.NoError(t, err)

	assert.Equal(t, 1, republished)
	require.Equal(t, 1, publisher.count())
	assert.Equal(t, "req-stuck", publisher.published[0].RequestID)
}

// A request that was only just accepted is almost certainly on its way to a worker
// already, so republishing it would be pure noise.
func TestSweeperIgnoresRecentRequests(t *testing.T) {
	ctx := context.Background()
	clock := time.Now()
	store, publisher, sweeper := newSweepFixture(t, &clock)

	queueRequest(t, store, "req-fresh")

	republished, err := sweeper.SweepOnce(ctx)
	require.NoError(t, err)

	assert.Zero(t, republished)
	assert.Zero(t, publisher.count())
}

// Only 'queued' means "a message is owed". Anything a worker has already picked up is
// the queue's problem, not the sweep's.
func TestSweeperIgnoresRequestsAlreadyBeingWorkedOn(t *testing.T) {
	ctx := context.Background()
	clock := time.Now()
	store, publisher, sweeper := newSweepFixture(t, &clock)

	queueRequest(t, store, "req-done")
	require.NoError(t, NewRebalanceWorker(store, testLogger()).Handle(ctx, models.RebalanceEvent{
		RequestID:  "req-done",
		UserID:     "1",
		Allocation: models.AllocationMap{"stocks": 70, "bonds": 20, "gold": 10},
		ObservedAt: clock,
	}))

	clock = clock.Add(time.Minute)

	republished, err := sweeper.SweepOnce(ctx)
	require.NoError(t, err)

	assert.Zero(t, republished)
	assert.Zero(t, publisher.count())
}

func TestSweeperRunStopsWhenContextIsCancelled(t *testing.T) {
	clock := time.Now()
	_, _, sweeper := newSweepFixture(t, &clock)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		sweeper.Run(ctx, 10*time.Millisecond)
		close(done)
	}()

	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("sweeper did not stop when its context was cancelled")
	}
}
