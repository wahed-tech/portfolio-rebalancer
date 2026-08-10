package models

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"time"
)

// AllocationMap is an asset -> percentage map, e.g. {"stocks": 60, "bonds": 30}.
//
// Stored as a single JSONB column rather than a child table: asset classes are open
// ended, and the rebalance calculation always needs the whole map at once.
type AllocationMap map[string]float64

func (a AllocationMap) Value() (driver.Value, error) {
	return json.Marshal(a)
}

func (a *AllocationMap) Scan(src any) error {
	switch v := src.(type) {
	case []byte:
		return json.Unmarshal(v, a)
	case string:
		return json.Unmarshal([]byte(v), a)
	case nil:
		*a = nil
		return nil
	default:
		return fmt.Errorf("allocation: cannot scan %T into AllocationMap", src)
	}
}

// Portfolio is a user together with the allocation they want to hold.
//
// TargetAllocation is written once at creation and never touched by a rebalance. It is
// the reference we rebalance back to; overwriting it with drifted values would make every
// later rebalance produce zero transactions while still appearing to succeed.
//
// The json tag is "allocation" because that is the assignment's API contract; the Go
// field name is longer so the two allocations in this system cannot be confused.
type Portfolio struct {
	UserID           string        `json:"user_id"`
	TargetAllocation AllocationMap `json:"allocation"`

	// Observation time of the most recent rebalance we applied, used to detect an event
	// that arrives out of order and has already been superseded.
	AppliedEventAt *time.Time `json:"-"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// UpdatedPortfolio is what the provider sends: where the portfolio actually sits after
// market movement. Despite the "new_allocation" wire name, it is not a new target.
type UpdatedPortfolio struct {
	UserID             string        `json:"user_id"`
	ObservedAllocation AllocationMap `json:"new_allocation"`
}

type Action string

const (
	ActionBuy  Action = "BUY"
	ActionSell Action = "SELL"
)

// RebalanceTransaction is one trade: what to do to a single asset to bring it back to
// its target weight. RebalancePercent is always positive — the direction is in Action.
type RebalanceTransaction struct {
	RequestID        string    `json:"request_id"`
	UserID           string    `json:"user_id"`
	Action           Action    `json:"action"`
	Asset            string    `json:"asset"`
	RebalancePercent float64   `json:"rebalance_percent"`
	CreatedAt        time.Time `json:"created_at"`
}
