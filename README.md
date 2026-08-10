# Portfolio Rebalancer

Keeps a user's investments in the mix they picked.

Say a user wants 60% stocks, 30% bonds, 10% gold. Six months later stocks have run up and
they're sitting at 70/20/10. A third-party provider tells us about the drift, and this
service figures out the trades that fix it:

```
sell 10% stocks  →  buy 10% bonds  →  back to 60/30/10
```

The brief also asks for something that survives load and failures. So `POST /rebalance`
doesn't do the maths while you wait. It saves the request, drops it on a queue, and replies.
A background worker picks it up.

**Stack:** Go 1.24 · PostgreSQL 16 · NATS JetStream · Docker

---

## Contents

- [Quick Start](#quick-start)
- [Target vs Observed](#target-vs-observed)
- [How It Works](#how-it-works)
- [The Maths](#the-maths)
- [Project Structure](#project-structure)
- [Why These Tools](#why-these-tools)
- [Design Decisions](#design-decisions)
- [API Reference](#api-reference)
- [Testing](#testing)
- [When Things Break](#when-things-break)
- [Configuration](#configuration)
- [Trade-offs](#trade-offs)

---

## Quick Start

```bash
docker compose up --build
```

You get PostgreSQL, NATS, and the service. Tables are created on startup. The service won't
accept traffic until both dependencies answer, so you never hit that "connection refused on
the first request" thing.

```bash
curl localhost:8080/health
```
```json
{"status":"ok","dependencies":{"nats":"ok","postgres":"ok"}}
```

Now the example from the brief:

```bash
# 1. Create the portfolio. This allocation is the target.
curl -X POST localhost:8080/portfolio \
  -H 'Content-Type: application/json' \
  -d '{"user_id": "1", "allocation": {"stocks": 60, "bonds": 30, "gold": 10}}'

# 2. The provider says the portfolio has drifted.
curl -X POST localhost:8080/rebalance \
  -H 'Content-Type: application/json' \
  -d '{"user_id": "1", "new_allocation": {"stocks": 70, "bonds": 20, "gold": 10}}'
# → {"request_id":"92f7de23-...","status":"queued"}

# 3. Read the answer.
curl localhost:8080/rebalance/92f7de23-...
```
```json
{
  "request": { "status": "completed", "attempts": 1 },
  "transactions": [
    { "action": "BUY",  "asset": "bonds",  "rebalance_percent": 10 },
    { "action": "SELL", "asset": "stocks", "rebalance_percent": 10 }
  ]
}
```

Sell 10% stocks, buy 10% bonds, nothing for gold. Matches what the brief expects.

`make demo` does all three steps for you.

Want to iterate on the code without rebuilding the image?

```bash
make dev      # Postgres + NATS in Docker, the API on your machine
```

---

## Target vs Observed

Two terms show up constantly and they're easy to mix up.

The **target** allocation is what the user wants to hold. It's set once, when the portfolio
is created, and nothing ever changes it.

The **observed** allocation is what they're actually holding right now, after the market
moved things around. That's what the provider sends us.

The API field is called `new_allocation` because that's what the brief calls it. It's a
confusing name, since it isn't a new target at all — it's the drift. In the code they're
`TargetAllocation` and `ObservedAllocation`, which can't be muddled.

This matters more than it sounds. If a rebalance ever wrote to the target, the target would
slowly creep toward whatever the market did. Every rebalance after that would come back with
zero trades and look perfectly healthy while doing nothing at all. It's the one bug in this
problem that hides.

---

## How It Works

```
  POST /portfolio                        POST /rebalance
  {stocks:60, bonds:30, gold:10}         {stocks:70, bonds:20, gold:10}
        │                                        │
        ▼                                        ▼
  ┌───────────┐                     ┌────────────────────────────┐
  │ portfolios│                     │ 1. save the request        │
  │  TARGET   │                     │    (status = queued)       │
  │           │                     │ 2. put it on the queue     │
  │  never    │                     │ 3. reply 202 straight away │
  │  rewritten│                     └─────────────┬──────────────┘
  └─────┬─────┘                                   │
        │                                         ▼
        │                                ┌─────────────────┐
        │                                │  NATS JetStream │
        │                                └────────┬────────┘
        │                                         │
        │                          ┌──────────────▼──────────────┐
        └────── reads the target ──│ worker                      │
                                   │ ONE database transaction:   │
                                   │   take the job              │
                                   │   lock the portfolio        │
                                   │   work out the trades       │
                                   │   save them, mark done      │
                                   └──────────────┬──────────────┘
                                                  ▼
                                        rebalance_transactions
                                        SELL stocks 10 · BUY bonds 10

     recovery sweep (every 15s) ──── anything still "queued" after 30 seconds
                                     never made it to the queue, so send it again
```

That bottom line is the [transactional outbox
pattern](#2-the-transactional-outbox-pattern-using-the-request-table-as-the-outbox), using
the request table as the outbox. It's what makes "once we've saved it, it will get done"
true even if the process dies a millisecond after the commit.

The API and the worker are the same binary. One process runs the HTTP server, the queue
consumer, and the sweep. Need more throughput? Run more copies — see [Scaling
out](#scaling-out).

### The database

Three tables:

```
portfolios                 the user and their target allocation
rebalance_requests         one row per update from the provider, plus its status
rebalance_transactions     the BUY/SELL trades we worked out
```

No users table. The brief says `/portfolio` is what creates users, and without login there's
nothing else to store about them.

### How a request moves

```
queued ──── a worker takes it ────► processing ──── success ────► completed
   ▲                                     │
   │                                     ├── something broke ──► failed ──┐
   │                                     │      (try again)               │
   └──────────── a worker takes it ──────┴────────────────────────────────┘
                                         │
                                         └── gave up ──► dead_letter
```

`completed` and `dead_letter` are the end. `failed` isn't, and that distinction matters: a
failed attempt has to stay pickup-able. Treat it as final and the retry shows up, sees a
status that looks done, and quietly bins the work.

---

## The Maths

For each asset, subtract what they have from what they want:

```
difference = target − observed

positive  →  they're short      →  BUY  the difference
negative  →  they're over       →  SELL the difference
about 0   →  already fine       →  no trade
```

Target `{stocks: 60, bonds: 30, gold: 10}`, observed `{stocks: 70, bonds: 20, gold: 10}`:

| Asset | Want | Have | Difference | Trade |
|---|---|---|---|---|
| bonds | 30 | 20 | +10 | **BUY 10%** |
| gold | 10 | 10 | 0 | none |
| stocks | 60 | 70 | −10 | **SELL 10%** |

The sells pay for the buys, so it always nets to zero. A rebalance changes the mix, never
the total.

The awkward cases:

| Case | What happens |
|---|---|
| Asset in the target, not held at all | Counts as 0% held, so BUY the whole amount |
| Asset held, not in the target | Counts as 0% wanted, so SELL the whole position |
| Difference of 0.00005% | No trade, see below |
| Allocation doesn't total 100 | Rejected with 422, nothing saved |
| Allocation has a negative number | Rejected with 422 |

That tiny-difference rule exists because computers can't hold decimals exactly. `60.0001 −
60.0` gives you `0.00010000000000331966`, not `0.0001`. Compare with `==` and you'll generate
trades for drift that isn't there. So anything under `0.0001` counts as zero.

Trades come back sorted by asset name. Not cosmetic: the same input always produces the same
rows in the same order, which matters when a message gets delivered twice.

---

## Project Structure

```
cmd/api/main.go              wires everything up, shuts it down cleanly

internal/
  config/                    reads settings from env, validates them
  models/                    the shared data types
  validate/                  what makes an allocation legal
  services/
    calculate.go             the maths. no database, no clock, no logging
    rebalance_service.go     takes a request and queues it
    rebalance_worker.go      pulls it off the queue and does the work
    portfolio.go             creating and reading portfolios
    sweeper.go               finds requests whose message went missing
  storage/
    store.go                 the database interface
    postgres.go              the real one
    memory.go                a fake one for tests
    migrations/              SQL that creates the tables
  queue/
    nats.go                  connecting, creating streams
    publisher.go             putting messages on
    consumer.go              taking them off, deciding retries
    backoff.go               how long to wait before retrying
  handlers/                  HTTP. decode, call a service, encode
  httpx/                     JSON helpers, error-to-status mapping

scripts/demo.sh              runs the brief's example end to end
```

Dependencies only point one direction: handlers → services → storage. Nothing lower reaches
back up.

---

## Why These Tools

**Go 1.24** — required by the brief.

**PostgreSQL**, where the brief suggested Elasticsearch. The data is relational: a user has a
portfolio, which has requests, which have trades. More to the point, the worker writes to
three tables and all three writes have to land together or not at all. Postgres has
transactions. Elasticsearch doesn't. The brief says "feel free to use any other database."

**NATS JetStream**, where the brief suggested Kafka. It writes messages to disk, redelivers
them if a worker dies, and lets you say "try this one again in 8 seconds" — which is exactly
what a retry ladder needs. All from one small binary. Kafka would mean running a cluster to
get the same thing. The brief says "feel free to use any other messaging system."

**Standard library HTTP.** Go 1.22 taught the built-in router about `POST /portfolio` and
`/portfolio/{user_id}`. Five endpoints don't justify pulling in a framework.

**No authentication.** The brief doesn't ask for it.

Four third-party packages total: the Postgres driver, the NATS client, a UUID generator, and
testify.

---

## Design Decisions

Five decisions carry most of the weight. Each one is here because something specific goes
wrong without it.

### 1. Reply first, do the work later

`POST /rebalance` saves the request, queues it, returns `202 Accepted`. It doesn't wait for
the maths.

The brief says the provider might send a lot of calls at once and the system has to cope and
stay up. Do the work inside the HTTP request and a burst eats every connection, while a
database hiccup turns into the caller's problem. This way the queue soaks up the burst, and
if something fails we retry it ourselves instead of asking the provider to.

The caller gets a `request_id` instead of an answer and has to check back. For a machine
pushing market data that's fine. For a human clicking a button it wouldn't be.

### 2. The transactional outbox pattern, using the request table as the outbox

Here's the problem. Saving to Postgres and publishing to NATS are two different systems, and
no database transaction can wrap a network call to a broker. So there's always a gap where
the request is saved but the message hasn't gone out. Crash in that gap and nobody will ever
process it. The caller polls a status that never changes.

This is a well-known problem with a well-known answer, the **transactional outbox**:

> Write the message into the same database transaction as the business data. A separate
> background process reads unsent messages from that table and publishes them. Since the
> message and the data commit together, a message can't go missing.

The textbook version adds a dedicated `outbox` table with a `published_at` column and a relay
process to drain it.

I didn't add the table, because we already have it. A row sitting in `status = 'queued'`
means precisely what an outbox row means: accepted, not yet handed over. So the service
publishes straight away, and one background loop — the recovery sweep — asks every 15
seconds:

```sql
SELECT ... FROM rebalance_requests
 WHERE status = 'queued'
   AND created_at < NOW() - INTERVAL '30 seconds'
```

Anything still sitting there never got its message. Publish it again.

```
  ┌──── ONE DATABASE TRANSACTION ────┐
  │  save the request (queued)       │   ← the outbox write
  └───────────── commit ─────────────┘
                  │
                  ▼
            publish to NATS
                  │
        ┌─────────┴─────────┐
     worked              failed / crashed
        │                   │
        ▼                   ▼
    202 to caller     row stays "queued"
                            │
                            ▼  within 30s
                     the sweep publishes it
```

Publishing twice is safe, which is what makes the shortcut work. Every message carries the
request ID as its message ID, and NATS remembers IDs it's seen recently and drops repeats.
Even if two copies got through, only one worker can take the job (decision 3).

What it costs: the textbook version recovers in milliseconds because its relay is always
running. Mine polls, so it takes up to 30 seconds. The guarantee is identical either way —
once the request is committed it will get processed — and I'd rather have one background loop
than a table plus a process for a market data feed. Payment authorisation would be a
different call.

### 3. Taking a job is one statement

Two workers can end up holding the same message. Read the status, decide in Go, then write,
and both can read "queued", both decide to go ahead, and both do the work.

So the check and the claim are the same statement:

```sql
UPDATE rebalance_requests
   SET status = 'processing', attempts = attempts + 1
 WHERE request_id = $1
   AND status IN ('queued', 'failed')
RETURNING ...
```

Postgres only lets one `UPDATE` touch a row at a time. The second worker blocks, then
re-evaluates the `WHERE` against the committed value. By then the status is `processing`, it
matches nothing, and that worker does nothing. No race, and it's one query instead of two.

Notice `'failed'` in there. A failed attempt has to be startable again. Leave it out and the
retry arrives, sees a status that looks final, acks the message and throws the work away —
you'd get one attempt instead of five, and nothing would look broken.

### 4. Writing the same trades twice writes nothing

Queues deliver at least once. The same message can turn up twice, say when the worker
finishes but its acknowledgement gets lost. Unguarded, the second delivery writes a second
set of trades and the user sells 20% of their stocks instead of 10%.

The database refuses:

```sql
UNIQUE (request_id, asset)
```

and the insert says:

```sql
INSERT INTO rebalance_transactions (...) VALUES (...)
ON CONFLICT (request_id, asset) DO NOTHING
```

A repeat delivery computes exactly the same rows, Postgres recognises them, nothing gets
written. No error either — a conflict here isn't a failure, it's the expected outcome.

The same trick covers the caller. Send an `Idempotency-Key` header and a retried POST lands
on the same primary key and gets the original request back instead of creating a second job.

### 5. One transaction for the whole job

Taking the job, reading the target, saving the trades, marking it done — all inside one
transaction, with the portfolio row locked.

That kills three problems at once.

Nothing ends up half-done. If the trades committed and then the status update failed, you'd
have a job that looks unfinished forever *and* a redelivery writing the trades again. Sharing
a commit boundary makes it impossible for those two to disagree.

Two workers can't touch the same user at the same time. NATS hands any message to any worker,
so it's no help here. `SELECT ... FOR UPDATE` on the portfolio row is: the second worker waits
until the first commits.

Any failure undoes everything. No partial writes to clean up.

### Smaller calls

| Decision | Reasoning |
|---|---|
| Retries back off: 2s, 4s, 8s, 16s, plus a random wobble | Hammering a struggling database every 2 seconds makes it worse. The wobble stops a hundred messages that failed together from all coming back at the same instant. |
| Errors are sorted into two kinds | "Try later" (database down) vs "this will never work" (invalid allocation, unknown user). The second kind goes straight to the dead-letter queue instead of burning five attempts to reach the same conclusion. |
| The dead-letter queue has no consumer | After five failures the message parks on a separate stream with the reason attached. Nothing drains it automatically — that would just be a slower retry loop. Its size is an alarm. Its contents are what you replay once you've fixed the cause. |
| Old updates that arrive late get skipped | Retries shuffle the order. A rebalance says where the portfolio *is*, so acting on a stale reading after a fresh one trades on the wrong numbers. Each portfolio remembers the timestamp it last applied and ignores anything older. |
| `DiscardNew` on the stream | If the queue ever fills, NATS refuses the new message instead of silently deleting old unprocessed ones. The request stays `queued` and the sweep retries it. |
| `NUMERIC(9,4)` for percentages | Exact decimal, not floating point. Percentages are decimal quantities. |
| Migrations run at startup behind a lock | `docker compose up` is genuinely all you need. If several copies boot together a Postgres advisory lock makes them queue up instead of colliding. |
| Ports 5433 and 4223 instead of 5432 and 4222 | Dev machines usually already have a database or a NATS server. Worse, the integration tests truncate tables — they must never be able to reach a database they don't own. |

---

## API Reference

| Method | Path | Does | Success |
|---|---|---|---|
| `POST` | `/portfolio` | Create a user and their target allocation | `201` |
| `GET` | `/portfolio/{user_id}` | Read the target allocation | `200` |
| `POST` | `/rebalance` | Accept an update, queue the work | `202` |
| `GET` | `/rebalance/{request_id}` | Status, plus any trades produced | `200` |
| `GET` | `/health` | Can we reach the database and the queue? | `200` / `503` |

**`POST /portfolio`**

```json
{"user_id": "1", "allocation": {"stocks": 60, "bonds": 30, "gold": 10}}
```

Percentages can't be negative and have to total 100.

**`POST /rebalance`**

```json
{"user_id": "1", "new_allocation": {"stocks": 70, "bonds": 20, "gold": 10}}
```

Optional `Idempotency-Key: <your-id>` header. Reuse the key and you get `200` with the
original `request_id` rather than a second job.

**`GET /rebalance/{request_id}`**

The request plus its trades. `transactions` is an empty array until the worker finishes,
never `null`.

Status codes:

| When | Code |
|---|---|
| JSON won't parse | `400` |
| JSON parses but the numbers are wrong | `422` |
| No such user, or no such request | `404` |
| Portfolio already exists | `409` |
| Same `Idempotency-Key` again | `200`, with the original request |
| Database unreachable | `503` |

NATS being down isn't an error. The request is saved, you still get `202`, and the sweep
delivers it when the broker comes back.

---

## Testing

### Automated

```bash
make test               # unit tests, race detector on, no Docker needed
make test-integration   # storage tests against a real PostgreSQL
make cover              # writes coverage.html
```

93 tests and subtests, all green under `-race`.

The storage interface has two implementations: the real Postgres one and an in-memory fake
for tests. The same contract suite runs against both. Without that the fake would drift, and
every test built on it would quietly stop meaning anything.

The tests I'd read first:

| Test | Proves |
|---|---|
| `TestRebalanceWorkerIsIdempotentAcrossRedelivery` | The same message twice still gives one set of trades |
| `TestRebalanceWorkerRetriesAFailedRequest` | A failed attempt gets picked back up |
| `TestRebalanceWorkerSkipsSupersededObservation` | An old reading arriving late is ignored |
| `TestSweeperRepublishesStaleQueuedRequests` | A request whose message vanished is recovered |
| `a portfolio lock serialises concurrent transactions` | Two workers really do take turns (real Postgres) |
| `TestConsumerDeadLettersPermanentErrorImmediately` | An impossible message doesn't burn five attempts |

### By hand, with curl

Start with `docker compose up --build -d`, then run through [Quick Start](#quick-start) for
the happy path.

**Bad input.** All of these are rejected before anything gets saved:

```bash
# totals 90, not 100
curl -i -X POST localhost:8080/portfolio -H 'Content-Type: application/json' \
  -d '{"user_id":"bad","allocation":{"stocks":60,"bonds":30}}'
# → 422  {"error":"allocation percentages must sum to 100: got 90"}

# a negative percentage
curl -i -X POST localhost:8080/portfolio -H 'Content-Type: application/json' \
  -d '{"user_id":"bad","allocation":{"stocks":110,"bonds":-10}}'
# → 422  {"error":"allocation percentages must not be negative: \"bonds\" is -10"}

# broken JSON
curl -i -X POST localhost:8080/portfolio -H 'Content-Type: application/json' -d '{"user_id":'
# → 400

# a user who doesn't exist
curl -i -X POST localhost:8080/rebalance -H 'Content-Type: application/json' \
  -d '{"user_id":"ghost","new_allocation":{"stocks":100}}'
# → 404
```

**The same request twice.** Send it, then send exactly the same thing again:

```bash
curl -i -X POST localhost:8080/rebalance -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: batch-99' \
  -d '{"user_id":"1","new_allocation":{"stocks":70,"bonds":20,"gold":10}}'
# → 202  {"request_id":"batch-99","status":"queued"}

curl -i -X POST localhost:8080/rebalance -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: batch-99' \
  -d '{"user_id":"1","new_allocation":{"stocks":70,"bonds":20,"gold":10}}'
# → 200  {"request_id":"batch-99","status":"completed"}
```

`200` not `202`, and the same ID. Check there's only one set of trades:

```bash
docker compose exec postgres psql -U postgres -d portfolio_rebalancer \
  -c "SELECT count(*) FROM rebalance_transactions WHERE request_id='batch-99';"
# → 2   (two trades, not four)
```

**Kill the queue and keep working:**

```bash
docker compose stop nats

curl -i -X POST localhost:8080/rebalance -H 'Content-Type: application/json' \
  -d '{"user_id":"1","new_allocation":{"stocks":80,"bonds":10,"gold":10}}'
# → 202 Accepted, not an error

curl localhost:8080/health
# → {"status":"degraded","dependencies":{"nats":"not connected","postgres":"ok"}}

docker compose start nats
# a few seconds later the sweep sends it and the status flips to completed
```

**Prove the sweep on its own.** Put a row straight into the database, as if its message had
never been sent. Nothing but the sweep can rescue this one:

```bash
docker compose exec -T postgres psql -U postgres -d portfolio_rebalancer <<'SQL'
INSERT INTO rebalance_requests
  (request_id, user_id, observed_allocation, observed_at, status, created_at, updated_at)
VALUES ('sweep-test', '1', '{"stocks":75,"bonds":15,"gold":10}',
        NOW() - INTERVAL '5 min', 'queued', NOW() - INTERVAL '5 min', NOW() - INTERVAL '5 min');
SQL

sleep 20
curl localhost:8080/rebalance/sweep-test          # → completed
docker compose logs api | grep "republished stale"
```

**A message that can never work.** Its allocation totals 90, so retrying is pointless:

```bash
docker compose exec -T postgres psql -U postgres -d portfolio_rebalancer <<'SQL'
INSERT INTO rebalance_requests
  (request_id, user_id, observed_allocation, observed_at, status, created_at, updated_at)
VALUES ('poison', '1', '{"stocks":60,"bonds":30}',
        NOW() - INTERVAL '5 min', 'queued', NOW() - INTERVAL '5 min', NOW() - INTERVAL '5 min');
SQL

sleep 20
curl localhost:8080/rebalance/poison
```
```
status  : dead_letter
attempts: 1          ← one, not five. no point retrying this
reason  : invalid allocation in event: allocation percentages must sum to 100: got 90
```

The message itself is kept:

```bash
curl -s "http://localhost:8223/jsz?streams=1" | grep -A2 REBALANCE_DLQ
```

**Clean shutdown:**

```bash
docker compose logs -f api &
docker compose stop api
```

You'll see `draining` → `consumer stopped` → `shutdown complete`. Whatever was mid-flight
finishes and gets acknowledged first.

### Poking at the data

```bash
docker compose exec postgres psql -U postgres -d portfolio_rebalancer

\dt
SELECT request_id, status, attempts FROM rebalance_requests ORDER BY created_at DESC LIMIT 5;
SELECT action, asset, rebalance_percent FROM rebalance_transactions ORDER BY created_at DESC LIMIT 5;
```

Every log line carries the `request_id`, so you can follow one job all the way through:

```bash
docker compose logs api | grep '"request_id":"batch-99"'
```

Done? `make down` stops everything and wipes the volumes.

---

## When Things Break

| What goes wrong | What happens | Lost? |
|---|---|---|
| Invalid allocation, or unknown user | Rejected before anything is written | No, nothing was saved |
| Postgres unreachable when a request arrives | `503` | No, refusing is the honest answer |
| **NATS down, or we crash right after saving** | Saved as `queued`, caller still gets `202`, the outbox sweep sends it later | **No** |
| NATS restarts | Messages are on disk | No |
| Queue hits its size limit | New messages refused, request stays `queued`, sweep retries | No |
| Same message delivered twice | The second worker finds nothing to take | No |
| A message that can never work | Straight to the dead-letter queue | No, stored with the reason |
| Database fails mid-job | Whole transaction rolled back | No, nothing half-written |
| Two workers get the same user | Second one waits for the first | No |
| An old reading arrives after a newer one | Skipped, marked done | No, skipping is correct |
| Worker crashes after saving, before acknowledging | NATS redelivers, the job's already done, nothing repeats | No |
| Caller retries a request that timed out | Same `Idempotency-Key`, same job | No duplicate |
| Five attempts all fail | Marked `dead_letter`, message kept for replay | No |
| `SIGTERM` mid-job | Finishes the current batch, acknowledges, exits | No |

### Scaling out

```bash
docker compose up -d --scale api=3     # drop the ports: line first, or front it with a load balancer
```

Every copy runs an HTTP server, a queue consumer, and a sweep. They share one NATS consumer,
so NATS gives each copy a different slice of the messages by itself. There's no coordination
code anywhere in this repo.

I tested three copies against an empty database: all three came up, the migration ran exactly
once, six rebalances were split two each, and all six finished.

---

## Configuration

Everything has a working default. You don't need to set anything.

| Variable | Default | What it is |
|---|---|---|
| `APP_PORT` | `8080` | HTTP port |
| `POSTGRES_DSN` | `postgres://postgres:postgres@localhost:5433/portfolio_rebalancer?sslmode=disable` | Database connection |
| `POSTGRES_MAX_CONNS` | `10` | Connection pool size |
| `NATS_URL` | `nats://localhost:4223` | Queue address |
| `NATS_STREAM` | `REBALANCE` | Stream holding work to be done |
| `NATS_SUBJECT` | `rebalance.requested` | Subject messages are published to |
| `NATS_CONSUMER` | `rebalance-workers` | Shared consumer name. Every copy uses the same one, which is how they split the work |
| `NATS_DLQ_STREAM` | `REBALANCE_DLQ` | Where hopeless messages go |
| `NATS_DLQ_SUBJECT` | `rebalance.dead` | Subject they're published to |
| `NATS_STREAM_REPLICAS` | `1` | Set to `3` on a real NATS cluster |
| `WORKER_MAX_ATTEMPTS` | `5` | Tries before giving up |

Settings are checked at startup and the service refuses to boot on a bad value. A service
that starts and then dies on its first request is much harder to debug than one that never
starts and tells you why.

---

## Trade-offs

**The sweep polls instead of relaying.** It runs every 15 seconds and resends anything queued
for more than 30, so a lost message can take 45 seconds to come back. A dedicated outbox table
with a relay process would do it in milliseconds. I didn't think that was worth an extra table
and an extra background process for a market data feed, where nothing is waiting on the other
end. Payment authorisation would be a different answer.

**I can't guarantee ordering, only spot when it's wrong.** NATS work queues hand any message
to any worker, so two updates for the same user can be processed backwards. Rather than
pretend that can't happen, every update carries a timestamp and the worker skips one older
than what it already applied. Real ordering would mean sharding the queue by user, which
mostly moves the problem somewhere else.

**Messages can arrive twice.** There's no such thing as exactly-once delivery between a queue
and a database. So instead of chasing it I made the second delivery harmless: the unique
constraint on `(request_id, asset)` means processing the same message twice writes the same
rows once.

**The API and the worker are one binary.** Easy to run, easy to follow, and scaling one scales
both. If ingest and processing ever had genuinely different load profiles I'd split them.
Right now they don't.
