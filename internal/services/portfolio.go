package services

import (
	"context"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/storage"
	"portfolio-rebalancer/internal/validate"
)

// PortfolioService handles portfolio creation and lookup.
type PortfolioService struct {
	store storage.Store
}

func NewPortfolioService(store storage.Store) *PortfolioService {
	return &PortfolioService{store: store}
}

// Create registers a user and the allocation they want to hold.
//
// The allocation stored here is the target. Nothing in the rebalance path ever writes
// to it — that is the property the whole service depends on, because a rebalance is
// defined as "move back to this".
func (s *PortfolioService) Create(ctx context.Context, p *models.Portfolio) error {
	if p.UserID == "" {
		return ErrMissingUserID
	}
	if err := validate.Allocation(p.TargetAllocation); err != nil {
		return err
	}
	return s.store.CreatePortfolio(ctx, p)
}

func (s *PortfolioService) Get(ctx context.Context, userID string) (*models.Portfolio, error) {
	return s.store.GetPortfolio(ctx, userID)
}
