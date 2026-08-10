package services

import (
	"reflect"
	"testing"

	"portfolio-rebalancer/internal/models"
)

func TestCalculateRebalance(t *testing.T) {
	tests := []struct {
		name    string
		target  map[string]float64
		current map[string]float64
		want    []models.RebalanceTransaction
	}{
		{
			name:    "README example: stocks overweight, bonds underweight",
			target:  map[string]float64{"stocks": 60, "bonds": 30, "gold": 10},
			current: map[string]float64{"stocks": 70, "bonds": 20, "gold": 10},
			want: []models.RebalanceTransaction{
				{UserID: "1", Action: models.ActionBuy, Asset: "bonds", RebalancePercent: 10},
				{UserID: "1", Action: models.ActionSell, Asset: "stocks", RebalancePercent: 10},
			},
		},
		{
			name:    "already on target produces no transactions",
			target:  map[string]float64{"stocks": 60, "bonds": 30, "gold": 10},
			current: map[string]float64{"stocks": 60, "bonds": 30, "gold": 10},
			want:    nil,
		},
		{
			name:    "asset the market introduced is sold off entirely",
			target:  map[string]float64{"stocks": 60, "bonds": 40},
			current: map[string]float64{"stocks": 55, "bonds": 40, "crypto": 5},
			want: []models.RebalanceTransaction{
				{UserID: "1", Action: models.ActionSell, Asset: "crypto", RebalancePercent: 5},
				{UserID: "1", Action: models.ActionBuy, Asset: "stocks", RebalancePercent: 5},
			},
		},
		{
			name:    "asset that drifted to nothing is bought back",
			target:  map[string]float64{"stocks": 60, "bonds": 30, "gold": 10},
			current: map[string]float64{"stocks": 70, "bonds": 30},
			want: []models.RebalanceTransaction{
				{UserID: "1", Action: models.ActionBuy, Asset: "gold", RebalancePercent: 10},
				{UserID: "1", Action: models.ActionSell, Asset: "stocks", RebalancePercent: 10},
			},
		},
		{
			name:    "fractional drift is rounded to two decimals",
			target:  map[string]float64{"stocks": 33.33, "bonds": 33.33, "gold": 33.34},
			current: map[string]float64{"stocks": 33.83, "bonds": 33.08, "gold": 33.09},
			want: []models.RebalanceTransaction{
				{UserID: "1", Action: models.ActionBuy, Asset: "bonds", RebalancePercent: 0.25},
				{UserID: "1", Action: models.ActionBuy, Asset: "gold", RebalancePercent: 0.25},
				{UserID: "1", Action: models.ActionSell, Asset: "stocks", RebalancePercent: 0.5},
			},
		},
		{
			name:    "drift below epsilon is ignored",
			target:  map[string]float64{"stocks": 60, "bonds": 40},
			current: map[string]float64{"stocks": 60.0001, "bonds": 39.9999},
			want:    nil,
		},
		{
			name:    "empty maps produce no transactions",
			target:  map[string]float64{},
			current: map[string]float64{},
			want:    nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := CalculateRebalance("1", tt.target, tt.current)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("CalculateRebalance() =\n  %+v\nwant\n  %+v", got, tt.want)
			}
		})
	}
}

// The sells and the buys must net out, or the rebalance would change the size
// of the portfolio instead of just its composition.
func TestCalculateRebalanceIsZeroSum(t *testing.T) {
	txs := CalculateRebalance("1",
		map[string]float64{"stocks": 60, "bonds": 30, "gold": 10},
		map[string]float64{"stocks": 72.5, "bonds": 18.25, "gold": 9.25},
	)

	net := 0.0
	for _, tx := range txs {
		if tx.Action == models.ActionSell {
			net += tx.RebalancePercent
		} else {
			net -= tx.RebalancePercent
		}
	}
	if net > 0.01 || net < -0.01 {
		t.Errorf("sells and buys do not net out: %v (%+v)", net, txs)
	}
}

// Map iteration order is randomised in Go, so an unsorted implementation would
// return the same transactions in a different order on different runs.
func TestCalculateRebalanceIsDeterministic(t *testing.T) {
	target := map[string]float64{"stocks": 25, "bonds": 25, "gold": 25, "cash": 25}
	current := map[string]float64{"stocks": 40, "bonds": 20, "gold": 20, "cash": 20}

	first := CalculateRebalance("1", target, current)
	for i := 0; i < 20; i++ {
		if got := CalculateRebalance("1", target, current); !reflect.DeepEqual(got, first) {
			t.Fatalf("run %d differs:\n  %+v\nvs\n  %+v", i, got, first)
		}
	}
}
