package models

import "testing"

func TestValidateAllocation(t *testing.T) {
	tests := []struct {
		name    string
		alloc   map[string]float64
		wantErr bool
	}{
		{"valid whole numbers", map[string]float64{"stocks": 60, "bonds": 30, "gold": 10}, false},
		{"valid single asset", map[string]float64{"stocks": 100}, false},
		{"valid with a zero-weight asset", map[string]float64{"stocks": 100, "gold": 0}, false},
		{"thirds within tolerance", map[string]float64{"a": 33.33, "b": 33.33, "c": 33.34}, false},
		{"empty", map[string]float64{}, true},
		{"nil", nil, true},
		{"under 100", map[string]float64{"stocks": 60, "bonds": 30}, true},
		{"over 100", map[string]float64{"stocks": 60, "bonds": 50}, true},
		{"negative percentage", map[string]float64{"stocks": 110, "bonds": -10}, true},
		{"empty asset name", map[string]float64{"": 100}, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := ValidateAllocation(tt.alloc); (err != nil) != tt.wantErr {
				t.Errorf("ValidateAllocation(%v) error = %v, wantErr %v", tt.alloc, err, tt.wantErr)
			}
		})
	}
}

func TestValidateRequiresUserID(t *testing.T) {
	valid := map[string]float64{"stocks": 100}

	if err := (Portfolio{Allocation: valid}).Validate(); err == nil {
		t.Error("Portfolio.Validate() accepted an empty user_id")
	}
	if err := (UpdatedPortfolio{NewAllocation: valid}).Validate(); err == nil {
		t.Error("UpdatedPortfolio.Validate() accepted an empty user_id")
	}
	if err := (Portfolio{UserID: "1", Allocation: valid}).Validate(); err != nil {
		t.Errorf("Portfolio.Validate() rejected a valid portfolio: %v", err)
	}
}

func TestTransactionDocIDIsUniquePerAsset(t *testing.T) {
	stocks := RebalanceTransaction{EventID: "evt-1", Asset: "stocks"}
	bonds := RebalanceTransaction{EventID: "evt-1", Asset: "bonds"}

	if stocks.DocID() == bonds.DocID() {
		t.Errorf("two assets in one event collide on %s", stocks.DocID())
	}
	// Same event replayed must reuse the id, so the write overwrites.
	if stocks.DocID() != (RebalanceTransaction{EventID: "evt-1", Asset: "stocks"}).DocID() {
		t.Error("DocID() is not stable across identical transactions")
	}
}
