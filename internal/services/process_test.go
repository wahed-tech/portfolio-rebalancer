package services

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/storage"
)

// fakeES points the storage package at a test server. ProcessRebalance calls
// storage directly, so this is where a test observes its reads and writes. The
// v8 client refuses to talk to anything that does not identify itself as
// Elasticsearch, hence the product header.
func fakeES(t *testing.T, handler http.HandlerFunc) {
	t.Helper()

	var ready atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Elastic-Product", "Elasticsearch")
		w.Header().Set("Content-Type", "application/json")
		// The handshake and index checks InitElastic does below belong to no test.
		if !ready.Load() {
			w.Write([]byte(`{}`))
			return
		}
		handler(w, r)
	}))
	t.Cleanup(srv.Close)

	if err := storage.InitElastic(context.Background(), srv.URL); err != nil {
		t.Fatalf("point storage at the test server: %v", err)
	}
	ready.Store(true)
}

// stubES serves target as the stored portfolio and captures what a rebalance
// writes back: the bulk body of transactions, and the updated portfolio. A
// non-zero getStatus makes the portfolio read fail with that status instead.
func stubES(t *testing.T, target *models.Portfolio, getStatus int) (bulk *string, updated *models.Portfolio) {
	t.Helper()

	var gotBulk string
	var gotPortfolio models.Portfolio

	fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/_bulk":
			raw, _ := io.ReadAll(r.Body)
			gotBulk = string(raw)
			w.Write([]byte(`{"errors":false,"items":[]}`))
		case r.Method == http.MethodGet: // the stored target allocation
			if getStatus != 0 {
				w.WriteHeader(getStatus)
				w.Write([]byte(`{"found":false}`))
				return
			}
			json.NewEncoder(w).Encode(map[string]any{"_source": target})
		default: // the drifted portfolio written back
			raw, _ := io.ReadAll(r.Body)
			if err := json.Unmarshal(raw, &gotPortfolio); err != nil {
				t.Errorf("portfolio write-back is not a portfolio: %v (%s)", err, raw)
			}
			w.Write([]byte(`{"result":"updated"}`))
		}
	})
	return &gotBulk, &gotPortfolio
}

func TestProcessRebalance(t *testing.T) {
	target := map[string]float64{"stocks": 60, "bonds": 30, "gold": 10}
	bulk, updated := stubES(t, &models.Portfolio{UserID: "1", Allocation: target, Current: target}, 0)

	drifted := map[string]float64{"stocks": 70, "bonds": 20, "gold": 10}
	txs, err := ProcessRebalance(context.Background(), models.RebalanceEvent{
		EventID:          "evt-1",
		UpdatedPortfolio: models.UpdatedPortfolio{UserID: "1", NewAllocation: drifted},
	})
	if err != nil {
		t.Fatalf("ProcessRebalance() error = %v", err)
	}

	if len(txs) != 2 {
		t.Fatalf("got %d transactions, want 2: %+v", len(txs), txs)
	}
	for _, tx := range txs {
		if tx.EventID != "evt-1" {
			t.Errorf("transaction %s missing event id: %+v", tx.Asset, tx)
		}
		// One timestamp stamps the whole rebalance, portfolio included.
		if !tx.CreatedAt.Equal(updated.UpdatedAt) {
			t.Errorf("transaction %s has CreatedAt %v, want the rebalance timestamp %v", tx.Asset, tx.CreatedAt, updated.UpdatedAt)
		}
	}
	if updated.UpdatedAt.IsZero() {
		t.Error("UpdatedAt was not set")
	}

	// Both transactions reach Elasticsearch in one bulk request: an action line
	// and a document line each.
	if lines := strings.Count(strings.TrimSuffix(*bulk, "\n"), "\n") + 1; lines != 4 {
		t.Errorf("bulk body has %d lines, want 4:\n%s", lines, *bulk)
	}

	// The target must survive untouched; only the drifted view moves.
	if updated.Allocation["stocks"] != 60 {
		t.Errorf("target allocation was mutated: %+v", updated.Allocation)
	}
	if updated.Current["stocks"] != 70 {
		t.Errorf("current allocation not updated: %+v", updated.Current)
	}
}

// Redelivery must not double up: the same event replayed produces the same
// transactions with the same document IDs, so Elasticsearch overwrites them.
func TestProcessRebalanceIsIdempotent(t *testing.T) {
	target := map[string]float64{"stocks": 60, "bonds": 40}
	stubES(t, &models.Portfolio{UserID: "1", Allocation: target, Current: target}, 0)

	event := models.RebalanceEvent{
		EventID:          "evt-1",
		UpdatedPortfolio: models.UpdatedPortfolio{UserID: "1", NewAllocation: map[string]float64{"stocks": 65, "bonds": 35}},
	}

	first, err := ProcessRebalance(context.Background(), event)
	if err != nil {
		t.Fatalf("first run: %v", err)
	}
	second, err := ProcessRebalance(context.Background(), event)
	if err != nil {
		t.Fatalf("second run: %v", err)
	}

	if len(first) != len(second) {
		t.Fatalf("replay produced %d transactions, first run produced %d", len(second), len(first))
	}
	for i := range first {
		if first[i].DocID() != second[i].DocID() {
			t.Errorf("replay changed document id: %s vs %s", first[i].DocID(), second[i].DocID())
		}
	}
}

func TestProcessRebalanceUnknownUser(t *testing.T) {
	stubES(t, nil, http.StatusNotFound)

	_, err := ProcessRebalance(context.Background(), models.RebalanceEvent{
		EventID:          "evt-1",
		UpdatedPortfolio: models.UpdatedPortfolio{UserID: "ghost", NewAllocation: map[string]float64{"stocks": 100}},
	})
	if !errors.Is(err, storage.ErrPortfolioNotFound) {
		t.Errorf("error = %v, want storage.ErrPortfolioNotFound", err)
	}
}

// The portfolio must not be marked rebalanced when its transactions never
// landed: a retry replays the bulk write harmlessly, the reverse order would
// leave a rebalance with nothing to show for it.
func TestProcessRebalanceStopsWhenTransactionsFail(t *testing.T) {
	target := map[string]float64{"stocks": 60, "bonds": 40}
	stored := &models.Portfolio{UserID: "1", Allocation: target, Current: target}

	wroteBack := false
	fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/_bulk":
			w.WriteHeader(http.StatusInternalServerError)
		case r.Method == http.MethodGet:
			json.NewEncoder(w).Encode(map[string]any{"_source": stored})
		default:
			wroteBack = true
			w.Write([]byte(`{"result":"updated"}`))
		}
	})

	_, err := ProcessRebalance(context.Background(), models.RebalanceEvent{
		EventID:          "evt-1",
		UpdatedPortfolio: models.UpdatedPortfolio{UserID: "1", NewAllocation: map[string]float64{"stocks": 65, "bonds": 35}},
	})
	if err == nil {
		t.Fatal("ProcessRebalance() error = nil, want the bulk failure")
	}
	if wroteBack {
		t.Error("portfolio was updated even though its transactions failed to save")
	}
}
