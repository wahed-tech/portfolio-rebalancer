//go:build integration

// These tests run the same contract as the in-memory store, but against a real
// Postgres. They are behind a build tag so `go test ./...` stays fast and needs no
// Docker, while `make test-integration` proves the two implementations agree.
//
// Without this, the fake could drift from the real thing and every test that relies on
// it would quietly stop meaning anything.
package storage_test

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"portfolio-rebalancer/internal/storage"
)

func TestPostgresStore(t *testing.T) {
	dsn := os.Getenv("POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("POSTGRES_TEST_DSN not set; run `make test-integration`")
	}

	runStoreContract(t, func(t *testing.T) storage.Store {
		ctx := context.Background()

		store, err := storage.NewPostgres(ctx, dsn, 4)
		require.NoError(t, err)
		require.NoError(t, store.Migrate(ctx))
		t.Cleanup(store.Close)

		// Each subtest gets a clean slate. TRUNCATE ... CASCADE follows the foreign
		// keys, so emptying portfolios clears the requests and trades beneath it.
		conn, err := pgx.Connect(ctx, dsn)
		require.NoError(t, err)
		defer conn.Close(ctx)

		_, err = conn.Exec(ctx, `TRUNCATE portfolios CASCADE`)
		require.NoError(t, err, fmt.Sprintf("could not reset test database at %s", dsn))

		return store
	})
}
