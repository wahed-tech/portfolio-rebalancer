// Package storage is the Elasticsearch layer: one package-level client
// initialised by InitElastic, index mappings, and the portfolio/transaction
// reads and writes. Nothing here works before InitElastic has run.
package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"portfolio-rebalancer/internal/models"

	"github.com/elastic/go-elasticsearch/v8"
)

const (
	portfoliosIndex   = "portfolios"
	transactionsIndex = "rebalance_transactions"
)

// ErrPortfolioNotFound lets callers tell "no such user" (a client error, and
// not worth retrying) apart from "Elasticsearch is unhappy" (retryable).
var ErrPortfolioNotFound = errors.New("portfolio not found")

var esClient *elasticsearch.Client

// Allocation maps have user-defined keys, so Elasticsearch infers their type
// from the first document it sees. A portfolio of {"stocks": 60} would map
// those fields as long, and the next document containing 59.5 would be
// rejected. These templates pin every allocation value to double up front.
const portfoliosMapping = `{
  "mappings": {
    "dynamic_templates": [
      { "allocation_percent": {
          "path_match": "allocation.*",
          "mapping": { "type": "double" } } },
      { "current_allocation_percent": {
          "path_match": "current_allocation.*",
          "mapping": { "type": "double" } } }
    ],
    "properties": {
      "user_id":    { "type": "keyword" },
      "updated_at": { "type": "date" }
    }
  }
}`

const transactionsMapping = `{
  "mappings": {
    "properties": {
      "event_id":          { "type": "keyword" },
      "user_id":           { "type": "keyword" },
      "action":            { "type": "keyword" },
      "asset":             { "type": "keyword" },
      "rebalance_percent": { "type": "double" },
      "created_at":        { "type": "date" }
    }
  }
}`

// InitElastic connects to Elasticsearch, retrying while the container comes up,
// then makes sure both indices exist with explicit mappings.
func InitElastic(ctx context.Context, url string) error {
	client, err := elasticsearch.NewClient(elasticsearch.Config{Addresses: []string{url}})
	if err != nil {
		return fmt.Errorf("create elasticsearch client: %w", err)
	}

	const attempts = 10
	for i := 1; ; i++ {
		res, pingErr := client.Info(client.Info.WithContext(ctx))
		if pingErr == nil {
			res.Body.Close()
			if res.IsError() {
				pingErr = fmt.Errorf("elasticsearch info: %s", res.Status())
			}
		}
		if pingErr == nil {
			break
		}
		if i == attempts {
			return fmt.Errorf("connect to elasticsearch after %d attempts: %w", attempts, pingErr)
		}
		log.Printf("elasticsearch not ready (%d/%d): %v", i, attempts, pingErr)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(3 * time.Second):
		}
	}

	esClient = client
	log.Println("connected to elasticsearch")

	for index, mapping := range map[string]string{
		portfoliosIndex:   portfoliosMapping,
		transactionsIndex: transactionsMapping,
	} {
		if err := ensureIndex(ctx, index, mapping); err != nil {
			return err
		}
	}
	return nil
}

func ensureIndex(ctx context.Context, index, mapping string) error {
	res, err := esClient.Indices.Exists([]string{index}, esClient.Indices.Exists.WithContext(ctx))
	if err != nil {
		return fmt.Errorf("check index %s: %w", index, err)
	}
	res.Body.Close()
	if res.StatusCode == http.StatusOK {
		return nil
	}

	create, err := esClient.Indices.Create(index,
		esClient.Indices.Create.WithContext(ctx),
		esClient.Indices.Create.WithBody(strings.NewReader(mapping)),
	)
	if err != nil {
		return fmt.Errorf("create index %s: %w", index, err)
	}
	defer create.Body.Close()

	// Another replica racing us to the same index is a success, not a failure.
	if create.IsError() && create.StatusCode != http.StatusBadRequest {
		return fmt.Errorf("create index %s: %s", index, create.String())
	}
	log.Printf("index %s ready", index)
	return nil
}

// Ping reports whether Elasticsearch is reachable, for the health endpoint.
func Ping(ctx context.Context) error {
	if esClient == nil {
		return errors.New("elasticsearch client not initialized")
	}
	res, err := esClient.Ping(esClient.Ping.WithContext(ctx))
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.IsError() {
		return fmt.Errorf("elasticsearch ping: %s", res.Status())
	}
	return nil
}

// SavePortfolio upserts a portfolio; the document ID is the user ID, so a user
// has exactly one document and a rewrite replaces it.
func SavePortfolio(ctx context.Context, p models.Portfolio) error {
	body, err := json.Marshal(p)
	if err != nil {
		return err
	}

	res, err := esClient.Index(portfoliosIndex, bytes.NewReader(body),
		esClient.Index.WithContext(ctx),
		esClient.Index.WithDocumentID(p.UserID),
	)
	if err != nil {
		return err
	}
	defer res.Body.Close()

	if res.IsError() {
		return fmt.Errorf("save portfolio %s: %s", p.UserID, res.String())
	}
	return nil
}

// GetPortfolio returns a user's stored portfolio, or ErrPortfolioNotFound.
func GetPortfolio(ctx context.Context, userID string) (*models.Portfolio, error) {
	res, err := esClient.Get(portfoliosIndex, userID, esClient.Get.WithContext(ctx))
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()

	if res.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("%w: %s", ErrPortfolioNotFound, userID)
	}
	if res.IsError() {
		return nil, fmt.Errorf("get portfolio %s: %s", userID, res.String())
	}

	var esResp struct {
		Source models.Portfolio `json:"_source"`
	}
	if err := json.NewDecoder(res.Body).Decode(&esResp); err != nil {
		return nil, err
	}
	return &esResp.Source, nil
}

// SaveTransactions writes a whole rebalance in one bulk request. Document IDs
// are deterministic (see RebalanceTransaction.DocID), so replaying an event
// overwrites the same documents instead of duplicating them.
func SaveTransactions(ctx context.Context, txs []models.RebalanceTransaction) error {
	if len(txs) == 0 {
		return nil
	}

	var buf bytes.Buffer
	for _, tx := range txs {
		meta, err := json.Marshal(map[string]any{
			"index": map[string]string{"_index": transactionsIndex, "_id": tx.DocID()},
		})
		if err != nil {
			return err
		}
		doc, err := json.Marshal(tx)
		if err != nil {
			return err
		}
		buf.Write(meta)
		buf.WriteByte('\n')
		buf.Write(doc)
		buf.WriteByte('\n')
	}

	// No refresh=wait_for here. It would block each bulk until the next refresh
	// cycle, capping a partition at roughly one event per second, and it buys
	// nothing: Elasticsearch refreshes every second on its own, and reads by
	// document ID are realtime regardless.
	res, err := esClient.Bulk(bytes.NewReader(buf.Bytes()), esClient.Bulk.WithContext(ctx))
	if err != nil {
		return err
	}
	defer res.Body.Close()

	if res.IsError() {
		return fmt.Errorf("bulk index transactions: %s", res.String())
	}

	// A 200 response can still carry per-document failures.
	var bulkResp struct {
		Errors bool `json:"errors"`
		Items  []map[string]struct {
			Status int             `json:"status"`
			Error  json.RawMessage `json:"error"`
		} `json:"items"`
	}
	if err := json.NewDecoder(res.Body).Decode(&bulkResp); err != nil {
		return fmt.Errorf("decode bulk response: %w", err)
	}
	if bulkResp.Errors {
		for _, item := range bulkResp.Items {
			for _, result := range item {
				if len(result.Error) > 0 {
					return fmt.Errorf("bulk index transactions: %s", result.Error)
				}
			}
		}
		return errors.New("bulk index transactions: unknown item failure")
	}
	return nil
}
