// Package validate holds the rules an allocation has to satisfy before we store it or
// act on it. They live here rather than inline in the handlers so that the HTTP entry
// point and the queue consumer are guarded by exactly the same checks.
package validate

import (
	"errors"
	"fmt"
	"math"

	"portfolio-rebalancer/internal/models"
)

// Tolerance is the band within which two percentages count as equal.
//
// Percentages do not round-trip cleanly through float64: 33.33 + 33.33 + 33.34 does
// not sum to exactly 100, and 60.0001 - 60.0 comes out as 0.00010000000000331966
// rather than 0.0001. Comparing with == would reject valid allocations and emit
// transactions for drift that does not exist, so every percentage comparison in this
// service goes through this band.
const Tolerance = 1e-4

// totalPercent is what a complete allocation adds up to.
const totalPercent = 100.0

var (
	ErrEmptyAllocation    = errors.New("allocation must contain at least one asset")
	ErrEmptyAssetName     = errors.New("asset name must not be empty")
	ErrNegativePercent    = errors.New("allocation percentages must not be negative")
	ErrAllocationNotTotal = errors.New("allocation percentages must sum to 100")
)

// Allocation reports whether an allocation map is one we can safely act on.
//
// The errors are sentinels so callers can map them onto HTTP status codes with
// errors.Is rather than by matching strings.
func Allocation(allocation models.AllocationMap) error {
	if len(allocation) == 0 {
		return ErrEmptyAllocation
	}

	total := 0.0
	for asset, percent := range allocation {
		if asset == "" {
			return ErrEmptyAssetName
		}
		if percent < 0 {
			return fmt.Errorf("%w: %q is %g", ErrNegativePercent, asset, percent)
		}
		total += percent
	}

	if math.Abs(total-totalPercent) > Tolerance {
		return fmt.Errorf("%w: got %g", ErrAllocationNotTotal, total)
	}

	return nil
}
