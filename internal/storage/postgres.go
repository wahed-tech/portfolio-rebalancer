package storage

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"portfolio-rebalancer/internal/models"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

// uniqueViolation is the SQLSTATE Postgres raises for a duplicate key. We lean on it
// rather than checking for existence first, because the constraint is atomic and a
// SELECT-then-INSERT is not.
const uniqueViolation = "23505"

// migrationLockKey is an arbitrary but fixed identifier for the advisory lock that
// serialises migrations across replicas. Any constant works as long as every replica
// uses the same one.
const migrationLockKey int64 = 8_472_331_905

type postgresStore struct {
	pool *pgxpool.Pool
}

// NewPostgres opens the pool and verifies the connection before returning, so a bad
// DSN fails at startup rather than on the first request.
func NewPostgres(ctx context.Context, dsn string, maxConns int32) (Store, error) {
	poolConfig, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse postgres dsn: %w", err)
	}

	// pgx defaults to max(4, NumCPU). Worth setting explicitly: the HTTP handlers,
	// the queue consumer and the recovery sweep all draw from this one pool, so its
	// size is a real capacity decision rather than an incidental default.
	poolConfig.MaxConns = maxConns

	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, fmt.Errorf("connect to postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	return &postgresStore{pool: pool}, nil
}

func (s *postgresStore) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }
func (s *postgresStore) Close()                         { s.pool.Close() }

// Migrate applies any embedded migration that has not run yet.
//
// This is a deliberately small runner rather than a migration library: the schema is
// one file, and shipping the SQL inside the binary means `docker compose up` is
// genuinely all you need to run the service.
func (s *postgresStore) Migrate(ctx context.Context) error {
	// Replicas start together, so without this two of them would both see a migration as
	// unapplied, both apply it, and the loser would fail on a duplicate version row and
	// take the process down. The advisory lock is held on one connection until we release
	// it, and a second process simply waits here.
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire migration connection: %w", err)
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrationLockKey); err != nil {
		return fmt.Errorf("take migration lock: %w", err)
	}
	defer func() {
		_, _ = conn.Exec(context.WithoutCancel(ctx),
			`SELECT pg_advisory_unlock($1)`, migrationLockKey)
	}()

	const createVersions = `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version    TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`
	if _, err := s.pool.Exec(ctx, createVersions); err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}

	entries, err := migrationFiles.ReadDir("migrations")
	if err != nil {
		return fmt.Errorf("read migrations: %w", err)
	}

	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			names = append(names, e.Name())
		}
	}
	// Filenames are numbered, so lexical order is apply order.
	slices.Sort(names)

	for _, name := range names {
		var applied bool
		err := s.pool.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)`, name,
		).Scan(&applied)
		if err != nil {
			return fmt.Errorf("check migration %s: %w", name, err)
		}
		if applied {
			continue
		}

		body, err := migrationFiles.ReadFile("migrations/" + name)
		if err != nil {
			return fmt.Errorf("read migration %s: %w", name, err)
		}

		// Schema change and version bump in one transaction, so a migration can never
		// be half applied and then recorded as done.
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("begin migration %s: %w", name, err)
		}

		if _, err := tx.Exec(ctx, string(body)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("apply migration %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO schema_migrations (version) VALUES ($1)`, name); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("record migration %s: %w", name, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit migration %s: %w", name, err)
		}
	}

	return nil
}

func (s *postgresStore) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin transaction: %w", err)
	}
	return &postgresTx{tx: tx}, nil
}

func (s *postgresStore) CreatePortfolio(ctx context.Context, p *models.Portfolio) error {
	const q = `
		INSERT INTO portfolios (user_id, target_allocation)
		VALUES ($1, $2)
		RETURNING created_at, updated_at`

	err := s.pool.QueryRow(ctx, q, p.UserID, p.TargetAllocation).
		Scan(&p.CreatedAt, &p.UpdatedAt)
	if isUniqueViolation(err) {
		return ErrConflict
	}
	if err != nil {
		return fmt.Errorf("create portfolio: %w", err)
	}
	return nil
}

func (s *postgresStore) GetPortfolio(ctx context.Context, userID string) (*models.Portfolio, error) {
	const q = `
		SELECT user_id, target_allocation, applied_event_at, created_at, updated_at
		  FROM portfolios
		 WHERE user_id = $1`

	var p models.Portfolio
	err := s.pool.QueryRow(ctx, q, userID).Scan(
		&p.UserID, &p.TargetAllocation, &p.AppliedEventAt, &p.CreatedAt, &p.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get portfolio: %w", err)
	}
	return &p, nil
}

func (s *postgresStore) CreateRequest(ctx context.Context, req *models.RebalanceRequest) error {
	const q = `
		INSERT INTO rebalance_requests
			(request_id, user_id, observed_allocation, observed_at, status)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING created_at, updated_at`

	err := s.pool.QueryRow(ctx, q,
		req.RequestID, req.UserID, req.ObservedAllocation, req.ObservedAt, string(req.Status),
	).Scan(&req.CreatedAt, &req.UpdatedAt)

	if isUniqueViolation(err) {
		return ErrConflict
	}
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	return nil
}

func (s *postgresStore) GetRequest(ctx context.Context, requestID string) (*models.RebalanceRequest, error) {
	const q = `
		SELECT request_id, user_id, observed_allocation, observed_at,
		       status, attempts, failure_reason, created_at, updated_at, completed_at
		  FROM rebalance_requests
		 WHERE request_id = $1`

	req, err := scanRequest(s.pool.QueryRow(ctx, q, requestID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get request: %w", err)
	}
	return req, nil
}

func (s *postgresStore) ListTransactions(ctx context.Context, requestID string) ([]models.RebalanceTransaction, error) {
	const q = `
		SELECT request_id, user_id, action, asset, rebalance_percent, created_at
		  FROM rebalance_transactions
		 WHERE request_id = $1
		 ORDER BY asset`

	rows, err := s.pool.Query(ctx, q, requestID)
	if err != nil {
		return nil, fmt.Errorf("list transactions: %w", err)
	}
	defer rows.Close()

	transactions := make([]models.RebalanceTransaction, 0)
	for rows.Next() {
		var t models.RebalanceTransaction
		if err := rows.Scan(&t.RequestID, &t.UserID, &t.Action, &t.Asset,
			&t.RebalancePercent, &t.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan transaction: %w", err)
		}
		transactions = append(transactions, t)
	}
	return transactions, rows.Err()
}

// MarkFailed and MarkDeadLetter run outside the main transaction on purpose. If the
// bookkeeping were part of it, it would roll back along with the work it is trying to
// record, and the attempt counter would never move.

func (s *postgresStore) MarkFailed(ctx context.Context, requestID, reason string, attempts int) error {
	return s.setFailureStatus(ctx, requestID, models.StatusFailed, reason, attempts)
}

func (s *postgresStore) MarkDeadLetter(ctx context.Context, requestID, reason string, attempts int) error {
	return s.setFailureStatus(ctx, requestID, models.StatusDeadLetter, reason, attempts)
}

func (s *postgresStore) setFailureStatus(
	ctx context.Context, requestID string, status models.RequestStatus, reason string, attempts int,
) error {
	// Guard against clobbering a terminal state: a late redelivery of work that has
	// since succeeded must not drag a completed request back to failed.
	const q = `
		UPDATE rebalance_requests
		   SET status = $2, failure_reason = $3, attempts = $4, updated_at = NOW()
		 WHERE request_id = $1
		   AND status NOT IN ('completed', 'dead_letter')`

	tag, err := s.pool.Exec(ctx, q, requestID, string(status), reason, attempts)
	if err != nil {
		return fmt.Errorf("mark %s: %w", status, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *postgresStore) FindStaleQueued(
	ctx context.Context, olderThan time.Duration, limit int,
) ([]models.RebalanceRequest, error) {

	// Two replicas sweeping the same row is harmless anyway. They republish the same event
	// with the same message ID, so JetStream's dedupe window drops the second copy, and
	// even if both arrived, StartProcessing means only one does any work.
	const q = `
		SELECT request_id, user_id, observed_allocation, observed_at,
		       status, attempts, failure_reason, created_at, updated_at, completed_at
		  FROM rebalance_requests
		 WHERE status = 'queued'
		   AND created_at < NOW() - $1::interval
		 ORDER BY created_at
		 LIMIT $2`

	rows, err := s.pool.Query(ctx, q, olderThan.String(), limit)
	if err != nil {
		return nil, fmt.Errorf("find stale queued: %w", err)
	}
	defer rows.Close()

	stale := make([]models.RebalanceRequest, 0)
	for rows.Next() {
		req, err := scanRequest(rows)
		if err != nil {
			return nil, fmt.Errorf("scan stale request: %w", err)
		}
		stale = append(stale, *req)
	}
	return stale, rows.Err()
}

type postgresTx struct {
	tx pgx.Tx
}

func (t *postgresTx) Commit(ctx context.Context) error { return t.tx.Commit(ctx) }

// Rollback after a successful Commit is a no-op, which is what makes
// `defer tx.Rollback(ctx)` safe as a catch-all at every call site.
func (t *postgresTx) Rollback(ctx context.Context) error { return t.tx.Rollback(ctx) }

func (t *postgresTx) StartProcessing(ctx context.Context, requestID string) (*models.RebalanceRequest, error) {
	// One statement checks the status and takes ownership. Postgres serialises
	// concurrent UPDATEs on a row, so a second worker blocks here and then re-evaluates
	// the WHERE against the committed value — by which point the status is 'processing'
	// and it matches nothing.
	//
	// 'failed' is in the predicate on purpose. It is a retriable state, not a terminal
	// one; leaving it out is what would make a NAK'd retry come back, see a terminal
	// status and be acknowledged away without doing the work.
	const q = `
		UPDATE rebalance_requests
		   SET status = 'processing', attempts = attempts + 1, updated_at = NOW()
		 WHERE request_id = $1
		   AND status IN ('queued', 'failed')
		RETURNING request_id, user_id, observed_allocation, observed_at,
		          status, attempts, failure_reason, created_at, updated_at, completed_at`

	req, err := scanRequest(t.tx.QueryRow(ctx, q, requestID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrAlreadyStarted
	}
	if err != nil {
		return nil, fmt.Errorf("start processing: %w", err)
	}
	return req, nil
}

func (t *postgresTx) LockPortfolio(ctx context.Context, userID string) (*models.Portfolio, error) {
	// FOR UPDATE holds the row until this transaction ends. A JetStream work queue
	// hands any message to any worker, so unlike a partitioned log it gives us no
	// per-user affinity — this lock is where that guarantee comes from instead.
	const q = `
		SELECT user_id, target_allocation, applied_event_at, created_at, updated_at
		  FROM portfolios
		 WHERE user_id = $1
		   FOR UPDATE`

	var p models.Portfolio
	err := t.tx.QueryRow(ctx, q, userID).Scan(
		&p.UserID, &p.TargetAllocation, &p.AppliedEventAt, &p.CreatedAt, &p.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("lock portfolio: %w", err)
	}
	return &p, nil
}

func (t *postgresTx) InsertTransactions(ctx context.Context, txns []models.RebalanceTransaction) error {
	if len(txns) == 0 {
		return nil
	}

	// ON CONFLICT DO NOTHING against UNIQUE (request_id, asset) is the idempotency
	// guarantee: a redelivered message recomputes exactly these rows and writes none
	// of them, instead of doubling the user's trades.
	const q = `
		INSERT INTO rebalance_transactions
			(request_id, user_id, action, asset, rebalance_percent)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (request_id, asset) DO NOTHING`

	batch := &pgx.Batch{}
	for _, txn := range txns {
		batch.Queue(q, txn.RequestID, txn.UserID, string(txn.Action), txn.Asset, txn.RebalancePercent)
	}

	results := t.tx.SendBatch(ctx, batch)
	for range txns {
		if _, err := results.Exec(); err != nil {
			_ = results.Close()
			return fmt.Errorf("insert transactions: %w", err)
		}
	}
	return results.Close()
}

func (t *postgresTx) SetAppliedEventAt(ctx context.Context, userID string, observedAt time.Time) error {
	const q = `
		UPDATE portfolios
		   SET applied_event_at = $2, updated_at = NOW()
		 WHERE user_id = $1`

	_, err := t.tx.Exec(ctx, q, userID, observedAt)
	if err != nil {
		return fmt.Errorf("set applied_event_at: %w", err)
	}
	return nil
}

func (t *postgresTx) CompleteRequest(ctx context.Context, requestID string) error {
	const q = `
		UPDATE rebalance_requests
		   SET status = 'completed', failure_reason = '', completed_at = NOW(), updated_at = NOW()
		 WHERE request_id = $1`

	_, err := t.tx.Exec(ctx, q, requestID)
	if err != nil {
		return fmt.Errorf("complete request: %w", err)
	}
	return nil
}

// rowScanner covers both pgx.Row and pgx.Rows so scanRequest works for single-row
// lookups and for iterating a result set.
type rowScanner interface {
	Scan(dest ...any) error
}

func scanRequest(row rowScanner) (*models.RebalanceRequest, error) {
	var req models.RebalanceRequest
	err := row.Scan(
		&req.RequestID, &req.UserID, &req.ObservedAllocation, &req.ObservedAt,
		&req.Status, &req.Attempts, &req.FailureReason,
		&req.CreatedAt, &req.UpdatedAt, &req.CompletedAt,
	)
	if err != nil {
		return nil, err
	}
	return &req, nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == uniqueViolation
}
