# Portfolio Rebalancer

Backend service for managing user portfolios and rebalancing them back to their
target allocation after market movement.

- `POST /portfolio` - create a user with their target allocation
- `POST /rebalance` - accept a market-drifted allocation from a third-party
  provider and work out the trades that restore the target
- `GET /health` - dependency check

Built with Go's standard library `net/http`, Elasticsearch for storage, and
Kafka for the async rebalance pipeline.

## Running

```sh
docker compose up --build
```

The API is on `:8080`, Elasticsearch on `:9200`. Kafka is reachable on the
compose network only, so use `docker compose exec kafka ...` for its CLI tools.

Run the tests with:

```sh
go test ./...              # everything
go test -cover ./...       # with coverage
go test ./internal/services -run TestCalculateRebalance -v
```

The tests need no Docker, no broker, and no Elasticsearch.

A Postman collection with request/response examples for every endpoint is in
[`docs/postman_collection.json`](docs/postman_collection.json). Import it and
run against the compose stack.

## Walkthrough

```sh
# 1. Create a user whose target is 60% stocks, 30% bonds, 10% gold.
curl -X POST localhost:8080/portfolio \
  -d '{"user_id":"1","allocation":{"stocks":60,"bonds":30,"gold":10}}'

# 2. The market moves. The provider reports the portfolio now sits at 70/20/10.
curl -X POST localhost:8080/rebalance \
  -d '{"user_id":"1","new_allocation":{"stocks":70,"bonds":20,"gold":10}}'
# {"event_id":"34f6b702...","status":"queued","user_id":"1"}

# 3. The worker restores the target: sell 10% stocks, buy 10% bonds.
curl 'localhost:9200/rebalance_transactions/_search?q=user_id:1&pretty'
```

```json
{ "user_id": "1", "action": "SELL", "asset": "stocks", "rebalance_percent": 10 }
{ "user_id": "1", "action": "BUY",  "asset": "bonds",  "rebalance_percent": 10 }
```

The stored portfolio keeps both views: the target it must return to, and where
the market has pushed it.

```sh
curl 'localhost:9200/portfolios/_doc/1?pretty'
```

```json
{
  "user_id": "1",
  "allocation":         { "stocks": 60, "bonds": 30, "gold": 10 },
  "current_allocation": { "stocks": 70, "bonds": 20, "gold": 10 },
  "updated_at": "2026-08-04T10:55:55Z"
}
```

## How a rebalance flows

```
POST /rebalance
      │
      ├─ validate ─── 400 on bad input, before anything else is touched
      │
      ├─ publish to Kafka, keyed by user_id ──► 202 Accepted
      │
      ▼
 consumer group "rebalance-workers"
      │
      ├─ decode ─── malformed or unknown user ──► dead-letter topic
      │
      ├─ read target allocation from Elasticsearch
      ├─ diff against the reported allocation ──► BUY / SELL transactions
      ├─ bulk-write transactions
      ├─ update current_allocation
      │
      └─ commit offset (only now)
```

## Architecture

```
cmd/api            wiring: config, dependency init, routes, graceful shutdown
internal/config    all environment variables read in one place
internal/handlers  HTTP: decode, validate, respond
internal/services  rebalance arithmetic and the processing pipeline
internal/worker    Kafka payload to domain call, and which errors are retryable
internal/kafka     producer, consumer group, retry and dead-letter handling
internal/storage   Elasticsearch client, index mappings, queries
internal/models    types and validation
```

`internal/services` holds the domain logic and depends on no HTTP and no Kafka,
so the arithmetic is testable in isolation.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `PORT` | `8080` | HTTP listen port |
| `ELASTICSEARCH_URL` | `http://localhost:9200` | Elasticsearch endpoint |
| `KAFKA_BROKER` | *(unset)* | Broker address |
| `KAFKA_TOPIC` | *(unset)* | Rebalance topic |
| `KAFKA_DLQ_TOPIC` | `<topic>.dlq` | Dead-letter topic |
| `KAFKA_GROUP_ID` | `rebalance-workers` | Consumer group |

With no broker configured, `/rebalance` processes inline and returns `200` with
the transactions in the body instead of `202`. That keeps `go run ./cmd/api`
against a bare Elasticsearch usable for local work, and is the only behavioural
difference between the two modes.