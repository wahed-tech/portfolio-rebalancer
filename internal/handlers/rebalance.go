package handlers

import (
	"log/slog"
	"net/http"

	"portfolio-rebalancer/internal/httpx"
	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/services"
)

// IdempotencyHeader lets a caller name its own request ID.
//
// Without it we cannot distinguish "the provider retried a POST that timed out" from
// "the provider sent a genuinely new observation", and we would process both — writing
// two sets of trades for one intent. With it, the retry collides on the primary key and
// we hand back the original request instead.
const IdempotencyHeader = "Idempotency-Key"

type RebalanceHandler struct {
	rebalances *services.RebalanceService
	log        *slog.Logger
}

func NewRebalanceHandler(rebalances *services.RebalanceService, log *slog.Logger) *RebalanceHandler {
	return &RebalanceHandler{rebalances: rebalances, log: log}
}

// acceptedResponse is the ingest response. It carries the request ID rather than the
// trades, because at this point no calculation has happened yet.
type acceptedResponse struct {
	RequestID string               `json:"request_id"`
	Status    models.RequestStatus `json:"status"`
}

// statusResponse reports where a request got to, and what it produced.
type statusResponse struct {
	Request      *models.RebalanceRequest      `json:"request"`
	Transactions []models.RebalanceTransaction `json:"transactions"`
}

// CreateRebalanceRequest takes an updated allocation from the provider and queues it.
//
//	POST /rebalance
//	{"user_id": "1", "new_allocation": {"stocks": 70, "bonds": 20, "gold": 10}}
//
// Returns 202 immediately: the work happens on the queue so that a burst of provider
// calls is absorbed rather than made to wait, which is the fault tolerance and load
// requirement in the brief.
func (h *RebalanceHandler) CreateRebalanceRequest(w http.ResponseWriter, r *http.Request) {
	var update models.UpdatedPortfolio
	if err := httpx.DecodeJSON(w, r, &update); err != nil {
		httpx.Error(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}

	request, alreadyExisted, err := h.rebalances.CreateRebalanceRequest(
		r.Context(), update, r.Header.Get(IdempotencyHeader))
	if err != nil {
		httpx.RespondError(w, r, h.log, "create rebalance request", err)
		return
	}

	body := acceptedResponse{RequestID: request.RequestID, Status: request.Status}

	// A repeated Idempotency-Key is the provider retrying a call that timed out, not a
	// client error — so it gets 200 with the original request rather than a conflict.
	if alreadyExisted {
		httpx.JSON(w, http.StatusOK, body)
		return
	}

	httpx.JSON(w, http.StatusAccepted, body)
}

// GetRebalanceStatus reports on a queued rebalance and returns whatever trades it produced.
//
//	GET /rebalance/{request_id}
func (h *RebalanceHandler) GetRebalanceStatus(w http.ResponseWriter, r *http.Request) {
	requestID := r.PathValue("request_id")

	request, transactions, err := h.rebalances.GetRebalanceStatus(r.Context(), requestID)
	if err != nil {
		httpx.RespondError(w, r, h.log, "get rebalance status", err)
		return
	}

	httpx.JSON(w, http.StatusOK, statusResponse{
		Request:      request,
		Transactions: transactions,
	})
}
