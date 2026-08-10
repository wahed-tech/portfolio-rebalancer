// Package handlers holds the HTTP layer. Handlers decode, delegate to a service, and
// encode — any decision worth testing lives in internal/services instead.
package handlers

import (
	"log/slog"
	"net/http"

	"portfolio-rebalancer/internal/httpx"
	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/services"
)

type PortfolioHandler struct {
	portfolios *services.PortfolioService
	log        *slog.Logger
}

func NewPortfolioHandler(portfolios *services.PortfolioService, log *slog.Logger) *PortfolioHandler {
	return &PortfolioHandler{portfolios: portfolios, log: log}
}

// CreatePortfolio registers a user and the allocation they want to hold.
//
//	POST /portfolio
//	{"user_id": "1", "allocation": {"stocks": 60, "bonds": 30, "gold": 10}}
//
// The allocation stored here is the target every later rebalance restores.
func (h *PortfolioHandler) CreatePortfolio(w http.ResponseWriter, r *http.Request) {
	var portfolio models.Portfolio
	if err := httpx.DecodeJSON(w, r, &portfolio); err != nil {
		httpx.Error(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}

	if err := h.portfolios.Create(r.Context(), &portfolio); err != nil {
		httpx.RespondError(w, r, h.log, "create portfolio", err)
		return
	}

	httpx.JSON(w, http.StatusCreated, portfolio)
}

// GetPortfolio returns a user's target allocation.
//
//	GET /portfolio/{user_id}
func (h *PortfolioHandler) GetPortfolio(w http.ResponseWriter, r *http.Request) {
	userID := r.PathValue("user_id")

	portfolio, err := h.portfolios.Get(r.Context(), userID)
	if err != nil {
		httpx.RespondError(w, r, h.log, "get portfolio", err)
		return
	}

	httpx.JSON(w, http.StatusOK, portfolio)
}
