.PHONY: help build run test test-integration cover lint demo down clean

# Port 5433 is what docker-compose publishes, deliberately not 5432 — the integration
# tests TRUNCATE, so they must never be able to reach a Postgres they do not own.
POSTGRES_TEST_DSN ?= postgres://postgres:postgres@localhost:5433/portfolio_rebalancer?sslmode=disable

help: ## Show the available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

build: ## Compile the binary
	go build -o bin/api ./cmd/api

run: ## Start everything with Docker
	docker compose up --build

dev: ## Run the API on the host against the containerised dependencies
	docker compose up -d postgres nats
	go run ./cmd/api

down: ## Stop everything and remove the volumes
	docker compose down -v

test: ## Unit tests — no Docker required
	go test -race ./...

test-integration: ## Contract tests against a real Postgres (needs `docker compose up postgres -d`)
	POSTGRES_TEST_DSN="$(POSTGRES_TEST_DSN)" go test -tags=integration -race ./internal/storage/...

cover: ## Unit test coverage, written to coverage.html
	go test -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html
	@go tool cover -func=coverage.out | tail -1

lint: ## Vet and formatting check
	go vet ./...
	@test -z "$$(gofmt -l ./cmd ./internal)" || (echo "gofmt needed:"; gofmt -l ./cmd ./internal; exit 1)

demo: ## Run the assignment's worked example end to end
	./scripts/demo.sh

clean: ## Remove build artefacts
	rm -rf bin coverage.out coverage.html
