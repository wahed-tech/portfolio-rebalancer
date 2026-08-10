package services

import (
	"context"
	"fmt"
	"time"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/storage"
)

// ProcessRebalance applies one provider update: it reads the user's untouched
// target allocation, derives the trades back towards it, stores them, and
// records where the portfolio has drifted to.
//
// It is idempotent. The inputs are the stored target (never mutated by this
// function) and the allocation carried in the event, so replaying an event
// recomputes identical transactions, which then overwrite themselves by
// document ID. That is what makes Kafka redelivery and worker retries safe.
func ProcessRebalance(ctx context.Context, event models.RebalanceEvent) ([]models.RebalanceTransaction, error) {
	portfolio, err := storage.GetPortfolio(ctx, event.UserID)
	if err != nil {
		return nil, err
	}

	txs := CalculateRebalance(event.UserID, portfolio.Allocation, event.NewAllocation)
	timestamp := time.Now().UTC()
	for i := range txs {
		txs[i].EventID = event.EventID
		txs[i].CreatedAt = timestamp
	}

	// Transactions first: if the portfolio update below fails, a retry replays
	// this write harmlessly. The reverse order would leave a rebalance recorded
	// as applied with no transactions to show for it.
	if err := storage.SaveTransactions(ctx, txs); err != nil {
		return nil, fmt.Errorf("save transactions for user %s: %w", event.UserID, err)
	}

	portfolio.Current = event.NewAllocation
	portfolio.UpdatedAt = timestamp
	if err := storage.SavePortfolio(ctx, *portfolio); err != nil {
		return nil, fmt.Errorf("update portfolio %s: %w", event.UserID, err)
	}

	return txs, nil
}
