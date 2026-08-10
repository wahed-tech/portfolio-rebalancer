// Package handlers is the HTTP edge: decode, validate, hand off to services or
// kafka, respond. No business rules live here.
package handlers

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"time"

	"portfolio-rebalancer/internal/kafka"
	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/services"
	"portfolio-rebalancer/internal/storage"
)

// requestTimeout bounds the work a single request may hold resources for.
const requestTimeout = 10 * time.Second

// HandlePortfolio creates or replaces a user's portfolio.
//
// Sample Request (POST /portfolio):
//
//	{
//	    "user_id": "1",
//	    "allocation": {"stocks": 60, "bonds": 30, "gold": 10}
//	}
func HandlePortfolio(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	var p models.Portfolio
	if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}
	if err := p.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	// A fresh portfolio has not drifted yet, so current equals the target.
	p.Current = copyAllocation(p.Allocation)
	p.UpdatedAt = time.Now().UTC()

	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()

	if err := storage.SavePortfolio(ctx, p); err != nil {
		log.Printf("save portfolio %s: %v", p.UserID, err)
		writeError(w, http.StatusInternalServerError, "failed to save portfolio")
		return
	}

	writeJSON(w, http.StatusCreated, p)
}

// HandleRebalance accepts a market-drifted allocation from the third-party
// provider.
//
// The request is validated and queued, not processed inline: the provider can
// burst as many calls as it likes and still get a fast answer, and the actual
// Elasticsearch work happens in a worker that can retry. When no broker is
// configured the same work runs inline instead, which keeps local runs usable.
//
// Sample Request (POST /rebalance):
//
//	{
//	    "user_id": "1",
//	    "new_allocation": {"stocks": 70, "bonds": 20, "gold": 10}
//	}
func HandleRebalance(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	var req models.UpdatedPortfolio
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}
	if err := req.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	event := models.RebalanceEvent{EventID: generateEventID(), UpdatedPortfolio: req}

	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()

	if !kafka.Enabled() {
		rebalanceInline(ctx, w, event)
		return
	}

	payload, err := json.Marshal(event)
	if err != nil {
		log.Printf("marshal rebalance event %s: %v", event.EventID, err)
		writeError(w, http.StatusInternalServerError, "failed to queue rebalance")
		return
	}

	// Keyed by user so all of a user's events stay ordered on one partition.
	if err := kafka.Publish(ctx, event.UserID, payload); err != nil {
		log.Printf("publish rebalance event %s: %v", event.EventID, err)
		writeError(w, http.StatusServiceUnavailable, "failed to queue rebalance")
		return
	}

	writeJSON(w, http.StatusAccepted, map[string]string{
		"event_id": event.EventID,
		"user_id":  event.UserID,
		"status":   "queued",
	})
}

func rebalanceInline(ctx context.Context, w http.ResponseWriter, event models.RebalanceEvent) {
	txs, err := services.ProcessRebalance(ctx, event)
	switch {
	case errors.Is(err, storage.ErrPortfolioNotFound):
		writeError(w, http.StatusNotFound, "portfolio not found for user "+event.UserID)
	case err != nil:
		log.Printf("rebalance user %s: %v", event.UserID, err)
		writeError(w, http.StatusInternalServerError, "failed to rebalance portfolio")
	default:
		if txs == nil {
			txs = []models.RebalanceTransaction{}
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"event_id":     event.EventID,
			"user_id":      event.UserID,
			"status":       "processed",
			"transactions": txs,
		})
	}
}

// HandleHealth reports whether the service can reach its dependencies. Used by
// the compose healthcheck and for debugging.
func HandleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	if err := storage.Ping(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"status":        "degraded",
			"elasticsearch": err.Error(),
			"kafka":         kafka.Enabled(),
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":        "ok",
		"elasticsearch": "ok",
		"kafka":         kafka.Enabled(),
	})
}

func copyAllocation(src map[string]float64) map[string]float64 {
	dst := make(map[string]float64, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func generateEventID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand only fails if the OS entropy source is broken; a
		// timestamp still gives the event an ID to be traced by.
		return "evt-" + time.Now().UTC().Format("20060102150405.000000000")
	}
	return hex.EncodeToString(b[:])
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		log.Printf("write response: %v", err)
	}
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}
