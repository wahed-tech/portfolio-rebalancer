package storage

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"portfolio-rebalancer/internal/models"

	"github.com/elastic/go-elasticsearch/v8"
)

// fakeES points the package-level client at a test server. The v8 client
// refuses to talk to anything that does not identify itself as Elasticsearch,
// hence the product header.
func fakeES(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Elastic-Product", "Elasticsearch")
		w.Header().Set("Content-Type", "application/json")
		handler(w, r)
	}))
	t.Cleanup(srv.Close)

	client, err := elasticsearch.NewClient(elasticsearch.Config{Addresses: []string{srv.URL}})
	if err != nil {
		t.Fatalf("build test client: %v", err)
	}
	orig := esClient
	esClient = client
	t.Cleanup(func() { esClient = orig })

	return srv
}

func sampleTransactions() []models.RebalanceTransaction {
	return []models.RebalanceTransaction{
		{EventID: "evt-1", UserID: "1", Action: models.ActionSell, Asset: "stocks", RebalancePercent: 10},
		{EventID: "evt-1", UserID: "1", Action: models.ActionBuy, Asset: "bonds", RebalancePercent: 10},
	}
}

// The bulk body is hand-built NDJSON, so it is worth asserting on its shape:
// an action line and a document line per transaction, with the deterministic
// document ID that makes replays overwrite instead of duplicate.
func TestSaveTransactionsBulkBody(t *testing.T) {
	var body string
	fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		body = string(raw)
		w.Write([]byte(`{"errors":false,"items":[]}`))
	})

	if err := SaveTransactions(context.Background(), sampleTransactions()); err != nil {
		t.Fatalf("SaveTransactions() error = %v", err)
	}

	lines := strings.Split(strings.TrimSuffix(body, "\n"), "\n")
	if len(lines) != 4 {
		t.Fatalf("bulk body has %d lines, want 4 (action + document per transaction):\n%s", len(lines), body)
	}
	for _, want := range []string{`"_id":"evt-1:stocks"`, `"_id":"evt-1:bonds"`, `"_index":"rebalance_transactions"`} {
		if !strings.Contains(body, want) {
			t.Errorf("bulk body missing %s:\n%s", want, body)
		}
	}
}

// Elasticsearch reports per-document failures inside a 200 response, so a bulk
// write that only checks the HTTP status would silently lose transactions.
func TestSaveTransactionsSurfacesItemErrors(t *testing.T) {
	fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"errors":true,"items":[
			{"index":{"status":201}},
			{"index":{"status":400,"error":{"type":"mapper_parsing_exception"}}}
		]}`))
	})

	err := SaveTransactions(context.Background(), sampleTransactions())
	if err == nil {
		t.Fatal("SaveTransactions() = nil, want the per-item failure surfaced")
	}
	if !strings.Contains(err.Error(), "mapper_parsing_exception") {
		t.Errorf("error = %v, want it to name the underlying failure", err)
	}
}

func TestSaveTransactionsSkipsEmptyBatch(t *testing.T) {
	fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("empty batch still called elasticsearch")
	})

	if err := SaveTransactions(context.Background(), nil); err != nil {
		t.Errorf("SaveTransactions(nil) error = %v", err)
	}
}

// A missing user has to be distinguishable from a broken cluster: one is a 404
// and must not be retried, the other is transient and must be.
func TestGetPortfolioNotFound(t *testing.T) {
	fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		w.Write([]byte(`{"_index":"portfolios","_id":"ghost","found":false}`))
	})

	_, err := GetPortfolio(context.Background(), "ghost")
	if !errors.Is(err, ErrPortfolioNotFound) {
		t.Errorf("error = %v, want ErrPortfolioNotFound", err)
	}
}

func TestGetPortfolioServerError(t *testing.T) {
	fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte(`{"error":"circuit_breaking_exception"}`))
	})

	_, err := GetPortfolio(context.Background(), "1")
	if err == nil {
		t.Fatal("GetPortfolio() = nil error on a 500")
	}
	if errors.Is(err, ErrPortfolioNotFound) {
		t.Error("a cluster failure was reported as a missing portfolio, so it would never be retried")
	}
}

func TestGetPortfolioDecodesSource(t *testing.T) {
	fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"_source":{
			"user_id":"1",
			"allocation":{"stocks":60,"bonds":30,"gold":10},
			"current_allocation":{"stocks":70,"bonds":20,"gold":10}
		}}`))
	})

	p, err := GetPortfolio(context.Background(), "1")
	if err != nil {
		t.Fatalf("GetPortfolio() error = %v", err)
	}
	if p.UserID != "1" || p.Allocation["stocks"] != 60 || p.Current["stocks"] != 70 {
		t.Errorf("decoded portfolio = %+v", p)
	}
}
