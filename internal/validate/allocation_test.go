package validate

import (
	"testing"

	"portfolio-rebalancer/internal/models"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAllocation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		allocation models.AllocationMap
		wantErr    error
	}{
		{
			name:       "three assets summing to 100",
			allocation: models.AllocationMap{"stocks": 60, "bonds": 30, "gold": 10},
		},
		{
			name:       "a single asset holding everything",
			allocation: models.AllocationMap{"stocks": 100},
		},
		{
			// Thirds do not divide cleanly into 100 and the sum lands a hair off in
			// float64. This is the case Tolerance exists for.
			name:       "thirds that only sum to 100 within tolerance",
			allocation: models.AllocationMap{"a": 33.33, "b": 33.33, "c": 33.34},
		},
		{
			name:       "nil map",
			allocation: nil,
			wantErr:    ErrEmptyAllocation,
		},
		{
			name:       "empty map",
			allocation: models.AllocationMap{},
			wantErr:    ErrEmptyAllocation,
		},
		{
			name:       "unnamed asset",
			allocation: models.AllocationMap{"": 100},
			wantErr:    ErrEmptyAssetName,
		},
		{
			// Sums to 100, but a short position is not something this service models.
			name:       "negative percentage",
			allocation: models.AllocationMap{"stocks": 110, "bonds": -10},
			wantErr:    ErrNegativePercent,
		},
		{
			name:       "sums to less than 100",
			allocation: models.AllocationMap{"stocks": 60, "bonds": 30},
			wantErr:    ErrAllocationNotTotal,
		},
		{
			name:       "sums to more than 100",
			allocation: models.AllocationMap{"stocks": 60, "bonds": 50},
			wantErr:    ErrAllocationNotTotal,
		},
		{
			name:       "off by less than the tolerance is accepted",
			allocation: models.AllocationMap{"stocks": 60.00005, "bonds": 39.99995},
		},
		{
			name:       "off by more than the tolerance is rejected",
			allocation: models.AllocationMap{"stocks": 60.001, "bonds": 39.99},
			wantErr:    ErrAllocationNotTotal,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Allocation(tt.allocation)

			if tt.wantErr == nil {
				require.NoError(t, err)
				return
			}
			// errors.Is rather than string matching, because callers map these
			// sentinels onto HTTP status codes the same way.
			assert.ErrorIs(t, err, tt.wantErr)
		})
	}
}
