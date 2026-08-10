// Package services holds the rebalance arithmetic and the pipeline that
// persists its result.
package services

import (
	"math"
	"sort"

	"portfolio-rebalancer/internal/models"
)

// epsilon is the smallest drift worth a transaction. Below it the difference is
// float noise or a rounding artefact, and emitting a 0.00% BUY helps nobody.
const epsilon = 0.001

// CalculateRebalance works out the trades that move a drifted portfolio back to
// its target allocation.
//
// For each asset, diff = current - target. A positive diff means the asset is
// overweight, so we SELL the excess; a negative diff means it is underweight,
// so we BUY the shortfall. Percentages are relative to the whole portfolio, so
// the sells and buys net out to zero.
//
// The function is deliberately pure: no clock, no I/O. CreatedAt is left to the
// caller so the arithmetic stays trivially testable.
func CalculateRebalance(userID string, target, current map[string]float64) []models.RebalanceTransaction {
	// Iterate the union of both maps: an asset the market introduced is absent
	// from the target (sell all of it), and one that drifted to nothing is
	// absent from current (buy it back).
	assets := make([]string, 0, len(target)+len(current))
	seen := make(map[string]bool, len(target)+len(current))
	for _, m := range []map[string]float64{target, current} {
		for asset := range m {
			if !seen[asset] {
				seen[asset] = true
				assets = append(assets, asset)
			}
		}
	}
	// Go randomises map iteration order; sort so output is stable and testable.
	sort.Strings(assets)

	var txs []models.RebalanceTransaction
	for _, asset := range assets {
		diff := current[asset] - target[asset]
		if math.Abs(diff) < epsilon {
			continue
		}

		action := models.ActionBuy
		if diff > 0 {
			action = models.ActionSell
		}

		txs = append(txs, models.RebalanceTransaction{
			UserID:           userID,
			Action:           action,
			Asset:            asset,
			RebalancePercent: round2(math.Abs(diff)),
		})
	}
	return txs
}

// round2 trims float subtraction artefacts (59.99999999999999) to the two
// decimal places a percentage is actually reported in.
func round2(v float64) float64 {
	return math.Round(v*100) / 100
}
