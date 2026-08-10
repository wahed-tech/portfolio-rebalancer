package handlers

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/services"
	"portfolio-rebalancer/internal/storage"
)

// The exact request shapes from the assignment README. If these need changing, the API
// has drifted away from the contract the brief asked for.
const (
	createPortfolioBody = `{"user_id": "1", "allocation": {"stocks": 60, "bonds": 30, "gold": 10}}`
	rebalanceBody       = `{"user_id": "1", "new_allocation": {"stocks": 70, "bonds": 20, "gold": 10}}`
)

// noopPublisher stands in for the queue. These tests are about the HTTP contract, so what
// matters is that no broker is needed to exercise it.
type noopPublisher struct{}

func (noopPublisher) Publish(context.Context, models.RebalanceEvent) error { return nil }

func newTestRouter(t *testing.T) *http.ServeMux {
	t.Helper()

	store := storage.NewMemory()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	return NewRouter(
		NewPortfolioHandler(services.NewPortfolioService(store), log),
		NewRebalanceHandler(services.NewRebalanceService(store, noopPublisher{}, log), log),
		NewHealthHandler(map[string]Check{
			"postgres": func(r *http.Request) error { return store.Ping(r.Context()) },
		}),
	)
}

func post(t *testing.T, router *http.ServeMux, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	return send(t, router, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
}

func postWithKey(t *testing.T, router *http.ServeMux, path, body, key string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	request.Header.Set(IdempotencyHeader, key)
	return send(t, router, request)
}

func get(t *testing.T, router *http.ServeMux, path string) *httptest.ResponseRecorder {
	t.Helper()
	return send(t, router, httptest.NewRequest(http.MethodGet, path, nil))
}

func send(t *testing.T, router *http.ServeMux, request *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, request)
	return recorder
}

// body decodes a JSON response so a test can read one field without declaring a struct.
func body(t *testing.T, recorder *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var decoded map[string]any
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &decoded))
	return decoded
}

// seedPortfolio creates the portfolio the rebalance tests operate on.
func seedPortfolio(t *testing.T, router *http.ServeMux) {
	t.Helper()
	require.Equal(t, http.StatusCreated, post(t, router, "/portfolio", createPortfolioBody).Code)
}

func TestCreatePortfolio(t *testing.T) {
	router := newTestRouter(t)

	recorder := post(t, router, "/portfolio", createPortfolioBody)

	require.Equal(t, http.StatusCreated, recorder.Code)
	response := body(t, recorder)
	assert.Equal(t, "1", response["user_id"])
	assert.Equal(t, map[string]any{"stocks": 60.0, "bonds": 30.0, "gold": 10.0}, response["allocation"])
}

func TestCreatePortfolioRejectsAllocationThatDoesNotSumTo100(t *testing.T) {
	router := newTestRouter(t)

	recorder := post(t, router, "/portfolio", `{"user_id": "1", "allocation": {"stocks": 60, "bonds": 30}}`)

	// 422 rather than 400: the JSON was fine, the values were not.
	assert.Equal(t, http.StatusUnprocessableEntity, recorder.Code)
}

func TestCreatePortfolioRejectsDuplicateUser(t *testing.T) {
	router := newTestRouter(t)
	seedPortfolio(t, router)

	recorder := post(t, router, "/portfolio", createPortfolioBody)

	assert.Equal(t, http.StatusConflict, recorder.Code)
}

func TestCreatePortfolioRejectsMalformedJSON(t *testing.T) {
	router := newTestRouter(t)

	recorder := post(t, router, "/portfolio", `{"user_id": `)

	assert.Equal(t, http.StatusBadRequest, recorder.Code)
}

func TestCreatePortfolioRejectsEmptyBody(t *testing.T) {
	router := newTestRouter(t)

	recorder := post(t, router, "/portfolio", "")

	assert.Equal(t, http.StatusBadRequest, recorder.Code)
}

// A streaming decoder stops after the first JSON value and ignores the rest, which would
// let this through. Reading the body and unmarshalling it rejects the whole request.
func TestCreatePortfolioRejectsTrailingGarbage(t *testing.T) {
	router := newTestRouter(t)

	recorder := post(t, router, "/portfolio", createPortfolioBody+` and then some junk`)

	assert.Equal(t, http.StatusBadRequest, recorder.Code)
}

func TestGetPortfolio(t *testing.T) {
	router := newTestRouter(t)
	seedPortfolio(t, router)

	recorder := get(t, router, "/portfolio/1")

	require.Equal(t, http.StatusOK, recorder.Code)
	assert.Equal(t, "1", body(t, recorder)["user_id"])
}

func TestGetPortfolioReturns404ForUnknownUser(t *testing.T) {
	router := newTestRouter(t)

	recorder := get(t, router, "/portfolio/ghost")

	assert.Equal(t, http.StatusNotFound, recorder.Code)
}

// Ingest returns 202 rather than the trades: the work happens on the queue, so at this
// point nothing has been calculated yet.
func TestCreateRebalanceRequestReturnsAccepted(t *testing.T) {
	router := newTestRouter(t)
	seedPortfolio(t, router)

	recorder := post(t, router, "/rebalance", rebalanceBody)

	require.Equal(t, http.StatusAccepted, recorder.Code)
	response := body(t, recorder)
	assert.NotEmpty(t, response["request_id"])
	assert.Equal(t, string(models.StatusQueued), response["status"])
}

func TestCreateRebalanceRequestReturns404ForUnknownUser(t *testing.T) {
	router := newTestRouter(t)

	recorder := post(t, router, "/rebalance", rebalanceBody)

	assert.Equal(t, http.StatusNotFound, recorder.Code)
}

// A repeated Idempotency-Key is the provider retrying a call that timed out, which is
// expected rather than an error — so it gets 200 and the original request ID back.
func TestCreateRebalanceRequestIsIdempotentPerKey(t *testing.T) {
	router := newTestRouter(t)
	seedPortfolio(t, router)

	first := postWithKey(t, router, "/rebalance", rebalanceBody, "provider-batch-42")
	require.Equal(t, http.StatusAccepted, first.Code)

	second := postWithKey(t, router, "/rebalance", rebalanceBody, "provider-batch-42")

	assert.Equal(t, http.StatusOK, second.Code)
	assert.Equal(t, body(t, first)["request_id"], body(t, second)["request_id"])
}

func TestGetRebalanceStatusReportsQueuedRequest(t *testing.T) {
	router := newTestRouter(t)
	seedPortfolio(t, router)

	accepted := post(t, router, "/rebalance", rebalanceBody)
	requestID := body(t, accepted)["request_id"].(string)

	recorder := get(t, router, "/rebalance/"+requestID)

	require.Equal(t, http.StatusOK, recorder.Code)
	response := body(t, recorder)

	request := response["request"].(map[string]any)
	assert.Equal(t, string(models.StatusQueued), request["status"])

	// No worker is running here, so there is nothing yet — but the field must still be an
	// empty array rather than null, so clients can iterate it unconditionally.
	assert.NotNil(t, response["transactions"])
	assert.Empty(t, response["transactions"])
}

func TestGetRebalanceStatusReturns404ForUnknownRequest(t *testing.T) {
	router := newTestRouter(t)

	recorder := get(t, router, "/rebalance/no-such-request")

	assert.Equal(t, http.StatusNotFound, recorder.Code)
}

func TestHealthReportsDependencies(t *testing.T) {
	router := newTestRouter(t)

	recorder := get(t, router, "/health")

	require.Equal(t, http.StatusOK, recorder.Code)
	response := body(t, recorder)
	assert.Equal(t, "ok", response["status"])
	assert.Equal(t, map[string]any{"postgres": "ok"}, response["dependencies"])
}
