// Package models holds the domain types and their validation rules.
package models

import (
	"errors"
	"fmt"
	"math"
	"time"
)

// allocationTolerance absorbs float rounding when checking that percentages
// add up to 100 (0.1+0.2 style drift, and clients sending 33.33/33.33/33.34).
const allocationTolerance = 0.01

// Action values for RebalanceTransaction.
const (
	ActionBuy  = "BUY"
	ActionSell = "SELL"
)

// Portfolio is the stored state for a user.
//
// Allocation is the *target*: what the user wants their portfolio to look
// like. It is written at creation and never touched by a rebalance, which is
// what makes it usable as the reference to rebalance back towards.
// Current is where the market has drifted the portfolio to.
type Portfolio struct {
	UserID     string             `json:"user_id"`
	Allocation map[string]float64 `json:"allocation"`
	Current    map[string]float64 `json:"current_allocation"`
	UpdatedAt  time.Time          `json:"updated_at"`
}

// UpdatedPortfolio is the third-party provider's view of a user after market
// movement.
type UpdatedPortfolio struct {
	UserID        string             `json:"user_id"`
	NewAllocation map[string]float64 `json:"new_allocation"`
}

// RebalanceEvent is an UpdatedPortfolio with an identity, so the same provider
// call replayed twice (their retry, our Kafka redelivery) lands on the same
// documents instead of duplicating transactions.
type RebalanceEvent struct {
	EventID string `json:"event_id"`
	UpdatedPortfolio
}

// RebalanceTransaction is one trade: move RebalancePercent of the portfolio
// into or out of Asset.
type RebalanceTransaction struct {
	EventID          string    `json:"event_id"`
	UserID           string    `json:"user_id"`
	Action           string    `json:"action"`
	Asset            string    `json:"asset"`
	RebalancePercent float64   `json:"rebalance_percent"`
	CreatedAt        time.Time `json:"created_at"`
}

// DocID is the deterministic Elasticsearch document ID for a transaction. One
// event yields at most one transaction per asset, so re-processing an event
// overwrites rather than appends.
func (t RebalanceTransaction) DocID() string {
	return t.EventID + ":" + t.Asset
}

func (p Portfolio) Validate() error {
	if p.UserID == "" {
		return errors.New("user_id is required")
	}
	return ValidateAllocation(p.Allocation)
}

func (u UpdatedPortfolio) Validate() error {
	if u.UserID == "" {
		return errors.New("user_id is required")
	}
	return ValidateAllocation(u.NewAllocation)
}

// ValidateAllocation enforces the invariant the whole service rests on: an
// allocation is a percentage split, so it must be non-negative and total 100.
func ValidateAllocation(alloc map[string]float64) error {
	if len(alloc) == 0 {
		return errors.New("allocation must not be empty")
	}

	total := 0.0
	for asset, percent := range alloc {
		if asset == "" {
			return errors.New("allocation contains an empty asset name")
		}
		if percent < 0 {
			return fmt.Errorf("allocation for %q must not be negative, got %v", asset, percent)
		}
		total += percent
	}

	if math.Abs(total-100) > allocationTolerance {
		return fmt.Errorf("allocation must total 100, got %.2f", total)
	}
	return nil
}
