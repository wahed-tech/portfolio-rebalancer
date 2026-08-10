package handlers

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/storage"
)

func post(t *testing.T, handler http.HandlerFunc, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	handler(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body)))
	return rec
}

// fakeES points the storage package at a test server. The handlers call storage
// directly, so intercepting Elasticsearch is how a test sees what they wrote.
// The v8 client refuses to talk to anything that does not identify itself as
// Elasticsearch, hence the product header.
//
// No broker is configured in tests, so kafka.Enabled() is false throughout and
// the rebalance handler takes the inline path.
func fakeES(t *testing.T, handler http.HandlerFunc) {
	t.Helper()

	var ready atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Elastic-Product", "Elasticsearch")
		w.Header().Set("Content-Type", "application/json")
		// The handshake and index checks InitElastic does below belong to no
		// test; only what the handler itself sends reaches the handler.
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

// rejectES fails the test if a request ever reaches Elasticsearch.
func rejectES(t *testing.T) {
	t.Helper()
	fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("invalid request reached elasticsearch: %s %s", r.Method, r.URL.Path)
	})
}

func TestHandlePortfolioCreates(t *testing.T) {
	var path string
	var doc []byte
	fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		doc, _ = io.ReadAll(r.Body)
		w.Write([]byte(`{"result":"created"}`))
	})

	rec := post(t, HandlePortfolio, `{"user_id":"1","allocation":{"stocks":60,"bonds":30,"gold":10}}`)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body: %s)", rec.Code, rec.Body)
	}
	// The document ID is the user id, so re-posting replaces the portfolio.
	if !strings.HasSuffix(path, "/portfolios/_doc/1") {
		t.Errorf("indexed at %q, want the portfolio keyed by user id", path)
	}

	var saved models.Portfolio
	if err := json.Unmarshal(doc, &saved); err != nil {
		t.Fatalf("indexed document is not a portfolio: %v (%s)", err, doc)
	}
	if saved.UserID != "1" || saved.Allocation["stocks"] != 60 {
		t.Errorf("persisted portfolio = %+v", saved)
	}
	// A new portfolio has not drifted, so current mirrors the target.
	if saved.Current["stocks"] != 60 || saved.Current["gold"] != 10 {
		t.Errorf("current allocation = %+v, want a copy of the target", saved.Current)
	}
	if saved.UpdatedAt.IsZero() {
		t.Error("UpdatedAt was not set")
	}
}

// The copy matters: sharing the map would make a later rebalance mutate the
// target it is supposed to rebalance towards.
func TestCopyAllocationIsIndependent(t *testing.T) {
	target := map[string]float64{"stocks": 100}
	current := copyAllocation(target)

	current["stocks"] = 42
	if target["stocks"] != 100 {
		t.Error("mutating current allocation also changed the target")
	}
}

func TestHandlePortfolioRejectsBadInput(t *testing.T) {
	rejectES(t)

	tests := []struct {
		name string
		body string
	}{
		{"malformed json", `{"user_id":`},
		{"missing user id", `{"allocation":{"stocks":100}}`},
		{"allocation does not total 100", `{"user_id":"1","allocation":{"stocks":60,"bonds":30}}`},
		{"negative allocation", `{"user_id":"1","allocation":{"stocks":110,"bonds":-10}}`},
		{"empty allocation", `{"user_id":"1","allocation":{}}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := post(t, HandlePortfolio, tt.body)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want 400", rec.Code)
			}
			var body map[string]string
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body["error"] == "" {
				t.Errorf("want a JSON error body, got %s", rec.Body)
			}
		})
	}
}

func TestHandlePortfolioStorageFailure(t *testing.T) {
	fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte(`{"error":"elasticsearch is down"}`))
	})

	rec := post(t, HandlePortfolio, `{"user_id":"1","allocation":{"stocks":100}}`)
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "elasticsearch is down") {
		t.Error("internal error detail leaked to the client")
	}
}

func TestHandlerRejectsNonPost(t *testing.T) {
	for _, handler := range []http.HandlerFunc{HandlePortfolio, HandleRebalance} {
		rec := httptest.NewRecorder()
		handler(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("status = %d, want 405", rec.Code)
		}
	}
}

func TestHandleRebalanceInline(t *testing.T) {
	var bulk string
	fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/_bulk":
			raw, _ := io.ReadAll(r.Body)
			bulk = string(raw)
			w.Write([]byte(`{"errors":false,"items":[]}`))
		case r.Method == http.MethodGet: // the stored target allocation
			w.Write([]byte(`{"_source":{"user_id":"1","allocation":{"stocks":60,"bonds":30,"gold":10}}}`))
		default: // the drifted portfolio written back
			w.Write([]byte(`{"result":"updated"}`))
		}
	})

	rec := post(t, HandleRebalance, `{"user_id":"1","new_allocation":{"stocks":70,"bonds":20,"gold":10}}`)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body: %s)", rec.Code, rec.Body)
	}
	var body struct {
		Status       string                        `json:"status"`
		Transactions []models.RebalanceTransaction `json:"transactions"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	// 70/20/10 against a 60/30/10 target: sell 10 of stocks, buy 10 of bonds.
	if body.Status != "processed" || len(body.Transactions) != 2 {
		t.Errorf("response = %+v", body)
	}
	if !strings.Contains(bulk, `"asset":"stocks"`) || !strings.Contains(bulk, `"action":"SELL"`) {
		t.Errorf("transactions were not persisted:\n%s", bulk)
	}
}

func TestHandleRebalanceUnknownUser(t *testing.T) {
	fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		w.Write([]byte(`{"found":false}`))
	})

	rec := post(t, HandleRebalance, `{"user_id":"ghost","new_allocation":{"stocks":100}}`)
	if rec.Code != http.StatusNotFound {
		t.Errorf("status = %d, want 404", rec.Code)
	}
}

func TestHandleRebalanceRejectsBadInput(t *testing.T) {
	rejectES(t)

	for _, body := range []string{
		`{"user_id":`,
		`{"new_allocation":{"stocks":100}}`,
		`{"user_id":"1","new_allocation":{"stocks":70,"bonds":20}}`,
	} {
		if rec := post(t, HandleRebalance, body); rec.Code != http.StatusBadRequest {
			t.Errorf("body %s: status = %d, want 400", body, rec.Code)
		}
	}
}

func TestHandleHealth(t *testing.T) {
	var down atomic.Bool
	fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		if down.Load() {
			w.WriteHeader(http.StatusInternalServerError)
		}
	})

	rec := httptest.NewRecorder()
	HandleHealth(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("healthy status = %d, want 200", rec.Code)
	}

	down.Store(true)
	rec = httptest.NewRecorder()
	HandleHealth(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("degraded status = %d, want 503", rec.Code)
	}
}

func TestGenerateEventIDIsUnique(t *testing.T) {
	seen := make(map[string]bool, 1000)
	for i := 0; i < 1000; i++ {
		id := generateEventID()
		if seen[id] {
			t.Fatalf("duplicate event id %s after %d draws", id, i)
		}
		seen[id] = true
	}
}
