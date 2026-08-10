package services

import (
	"slices"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/validate"
)

// CalculateRebalance works out the trades that move a portfolio from where it actually
// sits (observed) back to where the user wants it (target).
//
//	delta = target - observed
//	delta > 0  underweight -> BUY
//	delta < 0  overweight  -> SELL
//	delta ~ 0  on target   -> no trade
//
// An asset named by only one side is treated as 0% on the other, which covers opening a
// position from nothing and closing one out entirely.
//
// Pure function: no database, no clock, no logging. It is the piece most worth testing
// exhaustively, and having no dependencies is what makes that cheap.
func CalculateRebalance(userID, requestID string, target, observed models.AllocationMap) []models.RebalanceTransaction {
	assets := unionOfAssets(target, observed)

	transactions := make([]models.RebalanceTransaction, 0, len(assets))
	for _, asset := range assets {
		// A key missing from either map reads as 0.0, which is the semantics we want.
		delta := target[asset] - observed[asset]

		switch {
		case delta > validate.Tolerance:
			transactions = append(transactions, models.RebalanceTransaction{
				RequestID:        requestID,
				UserID:           userID,
				Action:           models.ActionBuy,
				Asset:            asset,
				RebalancePercent: delta,
			})

		case delta < -validate.Tolerance:
			transactions = append(transactions, models.RebalanceTransaction{
				RequestID:        requestID,
				UserID:           userID,
				Action:           models.ActionSell,
				Asset:            asset,
				RebalancePercent: -delta, // magnitude; Action carries the sign
			})

			// Anything inside the tolerance band is float noise rather than real drift.
		}
	}

	return transactions
}

// unionOfAssets returns every asset named by either allocation, sorted.
//
// The sort makes the output deterministic, so a replayed message computes byte-identical
// rows to the delivery before it.
func unionOfAssets(target, observed models.AllocationMap) []string {
	seen := make(map[string]struct{}, len(target)+len(observed))
	for asset := range target {
		seen[asset] = struct{}{}
	}
	for asset := range observed {
		seen[asset] = struct{}{}
	}

	assets := make([]string, 0, len(seen))
	for asset := range seen {
		assets = append(assets, asset)
	}
	slices.Sort(assets)

	return assets
}
