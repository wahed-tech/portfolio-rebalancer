-- Portfolios are keyed by user_id directly: the assignment's /portfolio endpoint is
-- what "creates users in our system", and with no authentication there is nothing
-- else to store about them, so a separate users table would hold only a foreign key.
CREATE TABLE IF NOT EXISTS portfolios (
    user_id           TEXT PRIMARY KEY,

    -- The allocation the user wants to hold.
    target_allocation JSONB       NOT NULL,

    -- Observation time of the most recent rebalance we applied. Retries can deliver
    -- events out of order, so this lets a worker recognise a stale observation and
    -- skip it instead of trading on it.
    applied_event_at  TIMESTAMPTZ,

    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- One row per update received from the provider.
--
-- request_id is the primary key and doubles as the idempotency key: a client that
-- retries a timed-out POST with the same Idempotency-Key collides here instead of
-- creating a second job.
CREATE TABLE IF NOT EXISTS rebalance_requests (
    request_id          TEXT PRIMARY KEY,
    user_id             TEXT        NOT NULL REFERENCES portfolios(user_id) ON DELETE CASCADE,

    -- Where the portfolio actually sits, per the provider. Not a new target.
    observed_allocation JSONB       NOT NULL,
    observed_at         TIMESTAMPTZ NOT NULL,

    status              TEXT        NOT NULL
        CHECK (status IN ('queued', 'processing', 'completed', 'failed', 'dead_letter')),

    attempts            INT         NOT NULL DEFAULT 0,
    failure_reason      TEXT        NOT NULL DEFAULT '',

    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at        TIMESTAMPTZ
);

-- The trades themselves. Append only: never updated, never deleted, which is what
-- makes this table the audit record of what the system decided to do.
CREATE TABLE IF NOT EXISTS rebalance_transactions (
    id                BIGSERIAL PRIMARY KEY,
    request_id        TEXT         NOT NULL REFERENCES rebalance_requests(request_id) ON DELETE CASCADE,
    user_id           TEXT         NOT NULL,
    action            TEXT         NOT NULL CHECK (action IN ('BUY', 'SELL')),
    asset             TEXT         NOT NULL,

    -- Always positive. The direction is carried by `action`, so a sell of 10% stores
    -- 10 rather than -10, and the CHECK enforces that rather than trusting the code.
    rebalance_percent NUMERIC(9,4) NOT NULL CHECK (rebalance_percent > 0),

    created_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    -- The idempotency guarantee. Delivery is at-least-once, so a redelivered message
    -- recomputes exactly these rows; the constraint plus ON CONFLICT DO NOTHING means
    -- the replay writes nothing rather than doubling the user's trades.
    UNIQUE (request_id, asset)
);

CREATE INDEX IF NOT EXISTS idx_transactions_user
    ON rebalance_transactions (user_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_requests_user
    ON rebalance_requests (user_id);

-- Partial index for the recovery sweep. It only ever looks for rows still sitting in
-- 'queued', which in a healthy system is close to none, so the index stays tiny no
-- matter how large the table grows.
CREATE INDEX IF NOT EXISTS idx_requests_queued
    ON rebalance_requests (created_at)
    WHERE status = 'queued';
