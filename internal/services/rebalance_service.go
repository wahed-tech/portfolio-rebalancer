package services

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/storage"
	"portfolio-rebalancer/internal/validate"
)

// Publisher hands a rebalance event to the queue.
//
// Declared here, next to the code that uses it rather than in the queue package that
// implements it, so this package can be tested with a fake and no broker running.
type Publisher interface {
	Publish(ctx context.Context, event models.RebalanceEvent) error
}

// RebalanceService is the ingest half of the system. It records an update from the
// provider and hands it to the queue; the calculation happens in the worker.
type RebalanceService struct {
	store     storage.Store
	publisher Publisher
	log       *slog.Logger

	// Injectable so tests can pin a request ID and a timestamp.
	newID func() string
	now   func() time.Time
}

func NewRebalanceService(store storage.Store, publisher Publisher, log *slog.Logger) *RebalanceService {
	return &RebalanceService{
		store:     store,
		publisher: publisher,
		log:       log,
		newID:     uuid.NewString,
		now:       time.Now,
	}
}

// CreateRebalanceRequest validates an update, records it as queued, and publishes it.
// alreadyExisted is true when this Idempotency-Key has been used before.
//
// A publish failure does not fail the request. The committed 'queued' row is our record
// that a message is owed, and the recovery sweep republishes anything still sitting
// there — which is why a broker outage does not stop us accepting work.
func (s *RebalanceService) CreateRebalanceRequest(
	ctx context.Context, update models.UpdatedPortfolio, idempotencyKey string,
) (request *models.RebalanceRequest, alreadyExisted bool, err error) {
	if update.UserID == "" {
		return nil, false, ErrMissingUserID
	}
	if err := validate.Allocation(update.ObservedAllocation); err != nil {
		return nil, false, err
	}

	// Fail fast on an unknown user: a synchronous 404 is more useful to the caller than
	// a job that dead-letters thirty seconds later.
	if _, err := s.store.GetPortfolio(ctx, update.UserID); err != nil {
		return nil, false, err
	}

	requestID := idempotencyKey
	if requestID == "" {
		requestID = s.newID()
	}

	request = &models.RebalanceRequest{
		RequestID:          requestID,
		UserID:             update.UserID,
		ObservedAllocation: update.ObservedAllocation,
		ObservedAt:         s.now(),
		Status:             models.StatusQueued,
	}

	err = s.store.CreateRequest(ctx, request)
	if errors.Is(err, storage.ErrConflict) {
		existing, getErr := s.store.GetRequest(ctx, requestID)
		if getErr != nil {
			return nil, false, getErr
		}
		return existing, true, nil
	}
	if err != nil {
		return nil, false, err
	}

	if err := s.publisher.Publish(ctx, models.EventFromRequest(request)); err != nil {
		s.log.WarnContext(ctx, "publish failed, leaving request for the recovery sweep",
			"request_id", request.RequestID, "user_id", request.UserID, "error", err)
	}

	return request, false, nil
}

// GetRebalanceStatus returns a request together with whatever trades it produced, so
// checking on a job and seeing its result is one call rather than two.
func (s *RebalanceService) GetRebalanceStatus(
	ctx context.Context, requestID string,
) (*models.RebalanceRequest, []models.RebalanceTransaction, error) {
	request, err := s.store.GetRequest(ctx, requestID)
	if err != nil {
		return nil, nil, err
	}

	transactions, err := s.store.ListTransactions(ctx, requestID)
	if err != nil {
		return nil, nil, err
	}

	return request, transactions, nil
}
