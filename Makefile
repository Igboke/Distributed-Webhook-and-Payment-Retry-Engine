# Distributed Webhook & Payment Retry Engine — developer one-command interface.
#
# Run `make` or `make help` for the list. Integration tests and drills spin up real
# containers; unit tests only need Go.

SHELL := /bin/bash
COMPOSE := docker compose
PYTHON ?= python3

TEST_DB_NAME ?= webhook-engine-test-db
TEST_DATABASE_PORT ?= 55432
TEST_DATABASE_URL ?= postgres://test:test@127.0.0.1:$(TEST_DATABASE_PORT)/test?sslmode=disable
PY_TEST_DB_NAME ?= webhook-engine-py-test-db
PY_TEST_REDIS_NAME ?= webhook-engine-py-test-redis
PY_TEST_DATABASE_PORT ?= 55433
PY_TEST_REDIS_PORT ?= 56379
PY_TEST_DATABASE_URL ?= postgres://test:test@127.0.0.1:$(PY_TEST_DATABASE_PORT)/test?sslmode=disable
PY_TEST_REDIS_URL ?= redis://127.0.0.1:$(PY_TEST_REDIS_PORT)/0

.DEFAULT_GOAL := help
.PHONY: help up down logs ps build test test-race test-integration vet fmt-check \
        test-python lint-python ci loadtest explain metrics openapi \
        simulate-payment simulate-duplicate simulate-chaos simulate-deadletter simulate-lease

help: ## Show available targets
	@grep -hE '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-22s\033[0m %s\n", $$1, $$2}'

up: ## Build and start the stack (creates .env from .env.example if missing) and wait until healthy
	@if [ ! -f .env ]; then cp .env.example .env; echo "created .env from .env.example"; fi
	@docker network inspect traced_traced >/dev/null 2>&1 || { \
		echo "error: Docker network 'traced_traced' not found."; \
		echo "       Start the Traced stack first (e.g. 'make up' in /home/daniel/traced), then retry."; \
		exit 1; }
	$(COMPOSE) up -d --build --wait --wait-timeout 240
	@echo
	@echo "Stack is up:"
	@echo "  webhook API (nginx):  http://localhost:8090"
	@echo "  Traced console:       http://localhost:8081"
	@echo "  Try: make simulate-payment"

down: ## Stop and remove containers (keeps the webhook-pgdata volume)
	$(COMPOSE) down --remove-orphans

logs: ## Follow logs from all services
	$(COMPOSE) logs -f --tail=100

ps: ## Show compose service status (including both worker replicas)
	$(COMPOSE) ps

build: ## Build all images without starting anything
	$(COMPOSE) build

test: ## Run Go unit tests (Postgres integration tests skip unless TEST_DATABASE_URL is set)
	cd engine && go test -count=1 ./...

test-race: ## Run Go unit tests with the race detector
	cd engine && go test -race -count=1 ./...

vet: ## Run go vet on the engine
	cd engine && go vet ./...

fmt-check: ## Check Go formatting (fails if gofmt would change files)
	@cd engine && files=$$(gofmt -l .); \
		if [ -n "$$files" ]; then echo "gofmt needed:"; echo "$$files"; exit 1; fi

lint-python: ## Run ruff over the FastAPI target services
	$(PYTHON) -m ruff check --config services/pyproject.toml services

test-python: ## Run target pytest suites against throwaway Postgres 16 + Redis containers
	@docker rm -f $(PY_TEST_DB_NAME) $(PY_TEST_REDIS_NAME) >/dev/null 2>&1 || true
	@docker run -d --rm --name $(PY_TEST_DB_NAME) \
		-e POSTGRES_USER=test -e POSTGRES_PASSWORD=test -e POSTGRES_DB=test \
		-p 127.0.0.1:$(PY_TEST_DATABASE_PORT):5432 postgres:16-alpine >/dev/null
	@docker run -d --rm --name $(PY_TEST_REDIS_NAME) \
		-p 127.0.0.1:$(PY_TEST_REDIS_PORT):6379 redis:7-alpine redis-server --save "" --appendonly no >/dev/null
	@trap 'docker rm -f $(PY_TEST_DB_NAME) $(PY_TEST_REDIS_NAME) >/dev/null 2>&1 || true' EXIT; \
		for i in $$(seq 1 60); do \
			docker exec $(PY_TEST_DB_NAME) pg_isready -U test -d test >/dev/null 2>&1 && \
			docker exec $(PY_TEST_REDIS_NAME) redis-cli ping >/dev/null 2>&1 && break; \
			sleep 0.5; \
		done; \
		cd services/orders-service && \
			TEST_DATABASE_URL='$(PY_TEST_DATABASE_URL)' TEST_REDIS_URL='$(PY_TEST_REDIS_URL)' \
			$(PYTHON) -m pytest -q && \
		cd ../ledger-service && \
			TEST_DATABASE_URL='$(PY_TEST_DATABASE_URL)' TEST_REDIS_URL='$(PY_TEST_REDIS_URL)' \
			$(PYTHON) -m pytest -q

ci: fmt-check vet test-integration lint-python test-python ## Local CI: Go + Postgres integration + Python target suites

loadtest: ## Run the stdlib load/latency probe (40 signed webhooks at 10/s, then settle)
	$(PYTHON) scripts/loadtest.py --requests 40 --rate 10 --concurrency 4

explain: ## EXPLAIN ANALYZE the queue claim/stats queries in the running webhook-db
	$(COMPOSE) exec -T webhook-db sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -v ON_ERROR_STOP=1 -f -' < scripts/explain.sql

metrics: ## Print the API process metrics from its internal-only listener
	$(COMPOSE) exec -T webhook-api wget -qO- http://127.0.0.1:9091/metrics

openapi: ## Print the embedded OpenAPI contract (served at /openapi.yaml)
	@curl -fsS http://localhost:8090/openapi.yaml

test-integration: ## Run the full Go suite (with -race) against a throwaway Postgres 16 container
	@docker rm -f $(TEST_DB_NAME) >/dev/null 2>&1 || true
	@docker run -d --rm --name $(TEST_DB_NAME) \
		-e POSTGRES_USER=test -e POSTGRES_PASSWORD=test -e POSTGRES_DB=test \
		-p 127.0.0.1:$(TEST_DATABASE_PORT):5432 postgres:16-alpine >/dev/null
	@trap 'docker rm -f $(TEST_DB_NAME) >/dev/null 2>&1 || true' EXIT; \
		for i in $$(seq 1 60); do \
			docker exec $(TEST_DB_NAME) pg_isready -U test -d test >/dev/null 2>&1 && break; \
			sleep 0.5; \
		done; \
		cd engine && TEST_DATABASE_URL='$(TEST_DATABASE_URL)' go test -race -count=1 -v ./...

simulate-payment: ## Happy path: signed webhook -> 202 -> both targets succeed -> linked trace verified
	$(PYTHON) scripts/simulate.py payment

simulate-duplicate: ## Idempotency drill: 202, then 200 duplicate_ignored, then 422 hash conflict
	$(PYTHON) scripts/simulate.py duplicate

simulate-chaos: ## Chaos drill: orders-service fails twice then succeeds; ledger-service runs exactly once
	$(PYTHON) scripts/simulate.py chaos

simulate-deadletter: ## Dead-letter + replay drill: 5 failures -> dead_letter -> 409 stale version -> 200 replay -> success
	$(PYTHON) scripts/simulate.py deadletter

simulate-lease: ## Stale lease drill: expire an in-flight lease by SQL; worker reclaims; target idempotency prevents double effect
	$(PYTHON) scripts/simulate.py lease
