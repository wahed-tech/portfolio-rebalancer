package handlers

import "net/http"

// NewRouter wires the endpoints.
//
// This is stdlib ServeMux rather than a framework. Since Go 1.22 it understands method
// and wildcard patterns, which covers everything four endpoints need — a router library
// would be a dependency bought with nothing.
func NewRouter(
	portfolios *PortfolioHandler,
	rebalances *RebalanceHandler,
	health *HealthHandler,
) *http.ServeMux {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /health", health.Check)

	mux.HandleFunc("POST /portfolio", portfolios.CreatePortfolio)
	mux.HandleFunc("GET /portfolio/{user_id}", portfolios.GetPortfolio)

	mux.HandleFunc("POST /rebalance", rebalances.CreateRebalanceRequest)
	mux.HandleFunc("GET /rebalance/{request_id}", rebalances.GetRebalanceStatus)

	return mux
}
