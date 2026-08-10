// Package worker bridges the queue and the domain: it turns a raw Kafka
// payload into a rebalance, and decides which failures are worth retrying.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"

	"portfolio-rebalancer/internal/kafka"
	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/services"
	"portfolio-rebalancer/internal/storage"
)

// HandleMessage applies one rebalance event.
//
// Errors wrapped with kafka.ErrPermanent are never retried: a payload that does
// not parse, or a user that does not exist, will fail identically forever, so
// it goes straight to the dead-letter topic. Everything else (Elasticsearch
// down, network blip) is transient and gets retried with backoff.
func HandleMessage(ctx context.Context, payload []byte) error {
	var event models.RebalanceEvent
	if err := json.Unmarshal(payload, &event); err != nil {
		return fmt.Errorf("%w: malformed rebalance event: %v", kafka.ErrPermanent, err)
	}
	if err := event.Validate(); err != nil {
		return fmt.Errorf("%w: invalid rebalance event: %v", kafka.ErrPermanent, err)
	}

	txs, err := services.ProcessRebalance(ctx, event)
	if err != nil {
		if errors.Is(err, storage.ErrPortfolioNotFound) {
			return fmt.Errorf("%w: %v", kafka.ErrPermanent, err)
		}
		return err
	}

	log.Printf("rebalanced user=%s event=%s transactions=%d", event.UserID, event.EventID, len(txs))
	return nil
}
