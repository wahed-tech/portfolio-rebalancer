package services

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/storage"
	"portfolio-rebalancer/internal/validate"
)

// fakePublisher records what would have gone to the queue, and can be told to fail.
type fakePublisher struct {
	mu        sync.Mutex
	published []models.RebalanceEvent
	err       error
}

func (p *fakePublisher) Publish(_ context.Context, event models.RebalanceEvent) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.err != nil {
		return p.err
	}
	p.published = append(p.published, event)
	return nil
}

func (p *fakePublisher) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.published)
}

func newRebalanceService(t *testing.T) (*RebalanceService, storage.Store, *fakePublisher) {
	t.Helper()
	store := storage.NewMemory()
	publisher := &fakePublisher{}
	seedPortfolio(t, store, "1")
	return NewRebalanceService(store, publisher, testLogger()), store, publisher
}

var drifted = models.UpdatedPortfolio{
	UserID:             "1",
	ObservedAllocation: models.AllocationMap{"stocks": 70, "bonds": 20, "gold": 10},
}

func TestCreateRebalanceRequestQueuesAndPublishes(t *testing.T) {
	ctx := context.Background()
	service, store, publisher := newRebalanceService(t)

	result, _, err := service.CreateRebalanceRequest(ctx, drifted, "")
	require.NoError(t, err)
	assert.Equal(t, models.StatusQueued, result.Status)
	assert.NotEmpty(t, result.RequestID)

	stored, err := store.GetRequest(ctx, result.RequestID)
	require.NoError(t, err)
	assert.Equal(t, models.StatusQueued, stored.Status)

	require.Equal(t, 1, publisher.count())
	assert.Equal(t, result.RequestID, publisher.published[0].RequestID)
}

// The provider retrying a POST that timed out is expected behaviour, not a client
// error: it has to get the original request back rather than a second job.
func TestCreateRebalanceRequestTreatsRepeatedIdempotencyKeyAsTheSameRequest(t *testing.T) {
	ctx := context.Background()
	service, _, publisher := newRebalanceService(t)

	first, alreadyExisted, err := service.CreateRebalanceRequest(ctx, drifted, "idem-key-1")
	require.NoError(t, err)
	require.False(t, alreadyExisted)

	second, alreadyExisted, err := service.CreateRebalanceRequest(ctx, drifted, "idem-key-1")
	require.NoError(t, err)

	assert.True(t, alreadyExisted, "a repeated key must be reported as already seen")
	assert.Equal(t, first.RequestID, second.RequestID)
	assert.Equal(t, 1, publisher.count(), "a retry must not enqueue a second job")
}

// A broker outage must not stop us accepting work. The committed 'queued' row is the
// record that a message is owed, and the recovery sweep delivers it later.
func TestCreateRebalanceRequestSucceedsWhenPublishFails(t *testing.T) {
	ctx := context.Background()
	service, store, publisher := newRebalanceService(t)
	publisher.err = errors.New("nats unreachable")

	result, _, err := service.CreateRebalanceRequest(ctx, drifted, "")
	require.NoError(t, err, "a publish failure must not fail the request")

	stored, err := store.GetRequest(ctx, result.RequestID)
	require.NoError(t, err)
	assert.Equal(t, models.StatusQueued, stored.Status,
		"the request stays queued so the sweep can find it")
}

func TestCreateRebalanceRequestRejectsUnknownUser(t *testing.T) {
	service, _, _ := newRebalanceService(t)

	_, _, err := service.CreateRebalanceRequest(context.Background(), models.UpdatedPortfolio{
		UserID:             "ghost",
		ObservedAllocation: models.AllocationMap{"stocks": 100},
	}, "")

	assert.ErrorIs(t, err, storage.ErrNotFound)
}

func TestCreateRebalanceRequestRejectsInvalidAllocation(t *testing.T) {
	service, _, publisher := newRebalanceService(t)

	_, _, err := service.CreateRebalanceRequest(context.Background(), models.UpdatedPortfolio{
		UserID:             "1",
		ObservedAllocation: models.AllocationMap{"stocks": 60, "bonds": 30}, // sums to 90
	}, "")

	assert.ErrorIs(t, err, validate.ErrAllocationNotTotal)
	assert.Zero(t, publisher.count(), "nothing invalid should reach the queue")
}

func TestCreateRebalanceRequestRejectsMissingUserID(t *testing.T) {
	service, _, _ := newRebalanceService(t)

	_, _, err := service.CreateRebalanceRequest(context.Background(), models.UpdatedPortfolio{
		ObservedAllocation: models.AllocationMap{"stocks": 100},
	}, "")

	assert.ErrorIs(t, err, ErrMissingUserID)
}

func TestGetRebalanceStatusReturnsRequestWithItsTransactions(t *testing.T) {
	ctx := context.Background()
	service, store, _ := newRebalanceService(t)

	queued, _, err := service.CreateRebalanceRequest(ctx, drifted, "")
	require.NoError(t, err)

	require.NoError(t, NewRebalanceWorker(store, testLogger()).
		Handle(ctx, models.EventFromRequest(queued)))

	request, transactions, err := service.GetRebalanceStatus(ctx, queued.RequestID)
	require.NoError(t, err)

	assert.Equal(t, models.StatusCompleted, request.Status)
	assert.Len(t, transactions, 2)
}

func TestGetRebalanceStatusReturnsNotFoundForUnknownRequest(t *testing.T) {
	service, _, _ := newRebalanceService(t)

	_, _, err := service.GetRebalanceStatus(context.Background(), "no-such-request")

	assert.ErrorIs(t, err, storage.ErrNotFound)
}
