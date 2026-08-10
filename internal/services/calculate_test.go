package services

import (
	"testing"

	"portfolio-rebalancer/internal/models"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testUserID    = "1"
	testRequestID = "req-7"
)

// wantTxn is the part of a transaction a test actually cares about. Comparing a slice
// of these also pins the output order, which CalculateRebalance guarantees.
type wantTxn struct {
	action  models.Action
	asset   string
	percent float64
}

func TestCalculateRebalance(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		target   models.AllocationMap
		observed models.AllocationMap
		want     []wantTxn
	}{
		{
			// The worked example from the assignment README.
			name:     "stocks drifted up and bonds down",
			target:   models.AllocationMap{"stocks": 60, "bonds": 30, "gold": 10},
			observed: models.AllocationMap{"stocks": 70, "bonds": 20, "gold": 10},
			want: []wantTxn{
				{models.ActionBuy, "bonds", 10},
				{models.ActionSell, "stocks", 10},
			},
		},
		{
			name:     "already on target produces no trades",
			target:   models.AllocationMap{"stocks": 60, "bonds": 30, "gold": 10},
			observed: models.AllocationMap{"stocks": 60, "bonds": 30, "gold": 10},
			want:     nil,
		},
		{
			// crypto is in the target but the portfolio does not hold it yet, so the
			// position is opened from zero and funded by selling down stocks.
			name:     "asset only in the target opens a position",
			target:   models.AllocationMap{"stocks": 80, "crypto": 20},
			observed: models.AllocationMap{"stocks": 100},
			want: []wantTxn{
				{models.ActionBuy, "crypto", 20},
				{models.ActionSell, "stocks", 20},
			},
		},
		{
			// crypto is held but is not part of the target at all, so the whole
			// position is sold rather than trimmed.
			name:     "asset only in the observed allocation is closed out",
			target:   models.AllocationMap{"stocks": 100},
			observed: models.AllocationMap{"stocks": 80, "crypto": 20},
			want: []wantTxn{
				{models.ActionSell, "crypto", 20},
				{models.ActionBuy, "stocks", 20},
			},
		},
		{
			// A delta of 0.00005 sits below validate.Tolerance, so it is representation
			// noise rather than drift anyone should trade on.
			name:     "drift inside the tolerance band is ignored",
			target:   models.AllocationMap{"stocks": 60.00005, "bonds": 39.99995},
			observed: models.AllocationMap{"stocks": 60, "bonds": 40},
			want:     nil,
		},
		{
			name:     "drift just above the tolerance band is traded",
			target:   models.AllocationMap{"stocks": 60.00011, "bonds": 39.99989},
			observed: models.AllocationMap{"stocks": 60, "bonds": 40},
			want: []wantTxn{
				{models.ActionSell, "bonds", 0.00011},
				{models.ActionBuy, "stocks", 0.00011},
			},
		},
		{
			name: "mixed buys, sells and no-ops across five assets",
			target: models.AllocationMap{
				"stocks": 40, "bonds": 30, "gold": 15, "realestate": 10, "commodities": 5,
			},
			observed: models.AllocationMap{
				"stocks": 50, "bonds": 25, "gold": 15, "realestate": 5, "commodities": 5,
			},
			want: []wantTxn{
				{models.ActionBuy, "bonds", 5},
				{models.ActionBuy, "realestate", 5},
				{models.ActionSell, "stocks", 10},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := CalculateRebalance(testUserID, testRequestID, tt.target, tt.observed)

			require.Len(t, got, len(tt.want))
			for i, want := range tt.want {
				assert.Equal(t, want.action, got[i].Action, "transaction %d: action", i)
				assert.Equal(t, want.asset, got[i].Asset, "transaction %d: asset", i)
				assert.InDelta(t, want.percent, got[i].RebalancePercent, 1e-9,
					"transaction %d: percent", i)
			}
		})
	}
}

// The identity fields are threaded through from the caller rather than derived, so
// this guards against a refactor quietly dropping one of them.
func TestCalculateRebalanceStampsIdentityFields(t *testing.T) {
	t.Parallel()

	target := models.AllocationMap{"stocks": 60, "bonds": 40}
	observed := models.AllocationMap{"stocks": 70, "bonds": 30}

	got := CalculateRebalance("user-abc", "req-xyz", target, observed)

	require.Len(t, got, 2)
	for _, tx := range got {
		assert.Equal(t, "user-abc", tx.UserID)
		assert.Equal(t, "req-xyz", tx.RequestID)
		assert.NotEmpty(t, tx.Asset)
	}
}

// A SELL records the magnitude of the drift, never a negative number — Action carries
// the direction. Anything downstream that read the sign instead would be wrong.
func TestCalculateRebalanceAlwaysReturnsPositivePercent(t *testing.T) {
	t.Parallel()

	target := models.AllocationMap{"stocks": 50, "bonds": 50}
	observed := models.AllocationMap{"stocks": 80, "bonds": 20}

	got := CalculateRebalance(testUserID, testRequestID, target, observed)

	require.NotEmpty(t, got)
	for _, tx := range got {
		assert.Positive(t, tx.RebalancePercent, "%s %s should be a positive magnitude",
			tx.Action, tx.Asset)
	}
}

// Handlers encode this result straight to JSON, and a nil slice marshals to `null`
// rather than `[]`. Returning an empty slice keeps the response shape stable for a
// portfolio that happens to need no trades.
func TestCalculateRebalanceReturnsEmptySliceNotNil(t *testing.T) {
	t.Parallel()

	allocation := models.AllocationMap{"stocks": 60, "bonds": 40}

	got := CalculateRebalance(testUserID, testRequestID, allocation, allocation)

	assert.NotNil(t, got)
	assert.Empty(t, got)
}
