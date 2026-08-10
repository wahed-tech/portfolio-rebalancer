package storage

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"portfolio-rebalancer/internal/models"
)

// memoryStore is an in-process Store used by the tests.
//
// It exists so the handlers, the worker and the retry policy can be tested without
// a running Postgres — which is what keeps those tests fast enough to run on every
// save, and lets CI cover them without Docker. It is not intended for production use.
type memoryStore struct {
	mu sync.Mutex

	portfolios   map[string]*models.Portfolio
	requests     map[string]*models.RebalanceRequest
	transactions map[string][]models.RebalanceTransaction // keyed by request_id

	// now is injectable so tests can control ordering and staleness without sleeping.
	now func() time.Time
}

func NewMemory() Store {
	return NewMemoryWithClock(time.Now)
}

// NewMemoryWithClock is NewMemory with the clock supplied, so a test can create rows
// that look older than they are instead of sleeping to make time pass.
func NewMemoryWithClock(now func() time.Time) Store {
	return &memoryStore{
		portfolios:   make(map[string]*models.Portfolio),
		requests:     make(map[string]*models.RebalanceRequest),
		transactions: make(map[string][]models.RebalanceTransaction),
		now:          now,
	}
}

func (m *memoryStore) Migrate(context.Context) error { return nil }
func (m *memoryStore) Ping(context.Context) error    { return nil }
func (m *memoryStore) Close()                        {}

func (m *memoryStore) CreatePortfolio(_ context.Context, p *models.Portfolio) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.portfolios[p.UserID]; exists {
		return ErrConflict
	}

	now := m.now()
	p.CreatedAt, p.UpdatedAt = now, now
	m.portfolios[p.UserID] = clonePortfolio(p)
	return nil
}

func (m *memoryStore) GetPortfolio(_ context.Context, userID string) (*models.Portfolio, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	p, ok := m.portfolios[userID]
	if !ok {
		return nil, ErrNotFound
	}
	return clonePortfolio(p), nil
}

func (m *memoryStore) CreateRequest(_ context.Context, req *models.RebalanceRequest) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.requests[req.RequestID]; exists {
		return ErrConflict
	}

	now := m.now()
	req.CreatedAt, req.UpdatedAt = now, now
	m.requests[req.RequestID] = cloneRequest(req)
	return nil
}

func (m *memoryStore) GetRequest(_ context.Context, requestID string) (*models.RebalanceRequest, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	req, ok := m.requests[requestID]
	if !ok {
		return nil, ErrNotFound
	}
	return cloneRequest(req), nil
}

func (m *memoryStore) ListTransactions(_ context.Context, requestID string) ([]models.RebalanceTransaction, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	stored := slices.Clone(m.transactions[requestID])
	slices.SortFunc(stored, func(a, b models.RebalanceTransaction) int {
		switch {
		case a.Asset < b.Asset:
			return -1
		case a.Asset > b.Asset:
			return 1
		default:
			return 0
		}
	})
	if stored == nil {
		stored = []models.RebalanceTransaction{}
	}
	return stored, nil
}

func (m *memoryStore) MarkFailed(_ context.Context, requestID, reason string, attempts int) error {
	return m.setFailureStatus(requestID, models.StatusFailed, reason, attempts)
}

func (m *memoryStore) MarkDeadLetter(_ context.Context, requestID, reason string, attempts int) error {
	return m.setFailureStatus(requestID, models.StatusDeadLetter, reason, attempts)
}

func (m *memoryStore) setFailureStatus(
	requestID string, status models.RequestStatus, reason string, attempts int,
) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	req, ok := m.requests[requestID]
	if !ok || req.Status.IsTerminal() {
		return ErrNotFound
	}

	req.Status = status
	req.FailureReason = reason
	req.Attempts = attempts
	req.UpdatedAt = m.now()
	return nil
}

func (m *memoryStore) FindStaleQueued(
	_ context.Context, olderThan time.Duration, limit int,
) ([]models.RebalanceRequest, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	cutoff := m.now().Add(-olderThan)

	stale := make([]models.RebalanceRequest, 0)
	for _, req := range m.requests {
		if req.Status == models.StatusQueued && req.CreatedAt.Before(cutoff) {
			stale = append(stale, *cloneRequest(req))
		}
	}

	// Map iteration is random, so sort to match Postgres' ORDER BY created_at and keep
	// the tests deterministic.
	slices.SortFunc(stale, func(a, b models.RebalanceRequest) int {
		return a.CreatedAt.Compare(b.CreatedAt)
	})
	if len(stale) > limit {
		stale = stale[:limit]
	}
	return stale, nil
}

// Begin emulates a database transaction: it holds the store lock until Commit or
// Rollback, and keeps a snapshot so a rollback really does undo the writes. That gives
// tests the same all-or-nothing behaviour Postgres provides.
func (m *memoryStore) Begin(context.Context) (Tx, error) {
	m.mu.Lock()
	return &memoryTx{store: m, snapshot: m.snapshot()}, nil
}

type memorySnapshot struct {
	portfolios   map[string]*models.Portfolio
	requests     map[string]*models.RebalanceRequest
	transactions map[string][]models.RebalanceTransaction
}

func (m *memoryStore) snapshot() memorySnapshot {
	snap := memorySnapshot{
		portfolios:   make(map[string]*models.Portfolio, len(m.portfolios)),
		requests:     make(map[string]*models.RebalanceRequest, len(m.requests)),
		transactions: make(map[string][]models.RebalanceTransaction, len(m.transactions)),
	}
	for k, v := range m.portfolios {
		snap.portfolios[k] = clonePortfolio(v)
	}
	for k, v := range m.requests {
		snap.requests[k] = cloneRequest(v)
	}
	for k, v := range m.transactions {
		snap.transactions[k] = slices.Clone(v)
	}
	return snap
}

func (m *memoryStore) restore(snap memorySnapshot) {
	m.portfolios = snap.portfolios
	m.requests = snap.requests
	m.transactions = snap.transactions
}

// memoryTx writes straight through to the store. Begin holds the lock, so nothing else
// can interleave, and the snapshot is what a Rollback restores.
type memoryTx struct {
	store    *memoryStore
	snapshot memorySnapshot
	done     bool
}

func (t *memoryTx) Commit(context.Context) error {
	if t.done {
		return nil
	}
	t.done = true
	t.store.mu.Unlock()
	return nil
}

// Rollback after a Commit is a no-op, matching pgx, so callers can always defer it.
func (t *memoryTx) Rollback(context.Context) error {
	if t.done {
		return nil
	}
	t.done = true
	t.store.restore(t.snapshot)
	t.store.mu.Unlock()
	return nil
}

func (t *memoryTx) StartProcessing(_ context.Context, requestID string) (*models.RebalanceRequest, error) {
	req, ok := t.store.requests[requestID]
	if !ok {
		return nil, ErrAlreadyStarted
	}
	// Same predicate as the SQL: 'failed' can be started again, terminal states cannot.
	if req.Status != models.StatusQueued && req.Status != models.StatusFailed {
		return nil, ErrAlreadyStarted
	}

	req.Status = models.StatusProcessing
	req.Attempts++
	req.UpdatedAt = t.store.now()
	return cloneRequest(req), nil
}

func (t *memoryTx) LockPortfolio(_ context.Context, userID string) (*models.Portfolio, error) {
	p, ok := t.store.portfolios[userID]
	if !ok {
		return nil, ErrNotFound
	}
	return clonePortfolio(p), nil
}

func (t *memoryTx) InsertTransactions(_ context.Context, txns []models.RebalanceTransaction) error {
	for _, txn := range txns {
		// Stands in for UNIQUE (request_id, asset) + ON CONFLICT DO NOTHING.
		existing := t.store.transactions[txn.RequestID]
		if slices.ContainsFunc(existing, func(e models.RebalanceTransaction) bool {
			return e.Asset == txn.Asset
		}) {
			continue
		}

		txn.CreatedAt = t.store.now()
		t.store.transactions[txn.RequestID] = append(existing, txn)
	}
	return nil
}

func (t *memoryTx) SetAppliedEventAt(_ context.Context, userID string, observedAt time.Time) error {
	p, ok := t.store.portfolios[userID]
	if !ok {
		return ErrNotFound
	}
	applied := observedAt
	p.AppliedEventAt = &applied
	p.UpdatedAt = t.store.now()
	return nil
}

func (t *memoryTx) CompleteRequest(_ context.Context, requestID string) error {
	req, ok := t.store.requests[requestID]
	if !ok {
		return ErrNotFound
	}
	now := t.store.now()
	req.Status = models.StatusCompleted
	req.FailureReason = ""
	req.CompletedAt = &now
	req.UpdatedAt = now
	return nil
}

func clonePortfolio(p *models.Portfolio) *models.Portfolio {
	out := *p
	out.TargetAllocation = maps.Clone(p.TargetAllocation)
	if p.AppliedEventAt != nil {
		applied := *p.AppliedEventAt
		out.AppliedEventAt = &applied
	}
	return &out
}

func cloneRequest(r *models.RebalanceRequest) *models.RebalanceRequest {
	out := *r
	out.ObservedAllocation = maps.Clone(r.ObservedAllocation)
	if r.CompletedAt != nil {
		completed := *r.CompletedAt
		out.CompletedAt = &completed
	}
	return &out
}
