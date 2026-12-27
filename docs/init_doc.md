Build a production-grade, fault-tolerant **Distributed Webhook & Payment Retry Engine** in this repository using a clean Hexagonal Architecture (Go 1.26 for the core engine + Python 3.12 FastAPI for two downstream target microservices), wired via Docker Compose to an existing external observability network (`traced_traced`).

### 1. System Topology (`docker-compose.yml`)
Use Compose project name `webhook-engine`. Connect to `traced_traced` (`external: true`) alongside an `internal` bridge network. Include these 6 services:
1. **`nginx` (`:8090` -> container `80`):** Reverse proxy in front of `webhook-api` with rate limiting (`limit_req_zone` at 20r/s burst 40) and clean proxy headers (`X-Forwarded-For`, `X-Real-IP`).
2. **`webhook-db` (`postgres:16-alpine`):** Internal network only, named volume `webhook-pgdata`, `pg_isready` healthcheck.
3. **`webhook-api` (Go 1.26):** Exposes internal `:8080` to `nginx`. Verifies HMAC signatures, enforces two-headed idempotency (unique event ID + SHA-256 payload fingerprint), persists events + fan-out delivery tasks atomically, emits root spans to Traced, and returns `202 Accepted` immediately.
4. **`webhook-worker` (Go 1.26, `deploy: replicas: 2`):** Two competing worker replicas polling `webhook-db` concurrently using PostgreSQL `SELECT ... FOR UPDATE SKIP LOCKED` + stale lease recovery so duplicate deliveries never occur even if a worker crashes mid-flight.
5. **`orders-service` (Python 3.12 FastAPI):** Downstream target 1 (`POST /fulfill-order`) with its own idempotency guard (`X-Idempotency-Key`) and a chaos control endpoint (`POST /chaos` to set `fail_next_n`, `error_rate`, or `latency_ms`).
6. **`ledger-service` (Python 3.12 FastAPI):** Downstream target 2 (`POST /credit-wallet`) with its own idempotency guard and `/chaos` endpoint, proving independent multi-target fan-out (if `orders-service` fails, `ledger-service` is NOT re-run on retry).

### 2. Directory Structure
```text
webhook-engine/
├── docker-compose.yml
├── Makefile                     # up, down, logs, test, test-race, simulate-payment, simulate-chaos, simulate-duplicate
├── .env.example                 # POSTGRES_*, TRACED_URL=http://api:8080, TRACED_API_KEY=, WEBHOOK_SECRET=
├── README.md                    # Architecture diagram, idempotency + locking tradeoffs, sabotage drills
├── TRADEOFFS.md                 # Concise engineering tradeoffs (<= 800 words)
├── engine/                      # Single Go binary supporting `api`, `worker`, and `migrate` subcommands
│   ├── Dockerfile
│   ├── go.mod                   # https://github.com and stdlib net/http
│   ├── cmd/engine/main.go
│   └── internal/
│       ├── domain/              # WebhookEvent, DeliveryTask, DeliveryAttempt, Status, HMAC verify, Backoff math
│       ├── ports/               # EventRepository, Tracer interfaces
│       ├── app/                 # ReceiverService, DispatcherWorker, ReplayService
│       └── adapters/
│           ├── postgres/        # Embedded SQL migrations, atomic ingest, FOR UPDATE SKIP LOCKED claimer
│           ├── httpapi/         # Routes, middleware, panic recovery, JSON errors
│           └── traced/          # Buffered async HTTP client posting spans to TRACED_URL/spans
└── services/
    ├── orders-service/          # Dockerfile, requirements.txt, main.py, tracer.py
    └── ledger-service/          # Dockerfile, requirements.txt, main.py, tracer.py
```

### 3. PostgreSQL Schema (`engine/internal/adapters/postgres/migrations/0001_init.sql`)
Use forward-only embedded SQL migrations:
- **`webhook_events`**:
  - `id` UUID PRIMARY KEY
  - `provider` TEXT NOT NULL (`paystack`, `stripe`)
  - `provider_event_id` TEXT NOT NULL
  - `event_type` TEXT NOT NULL (e.g., `charge.success`)
  - `payload` JSONB NOT NULL
  - `payload_hash` TEXT NOT NULL (SHA-256 hex of raw request body for payload fingerprinting)
  - `trace_id` TEXT NOT NULL (32-char lowercase hex)
  - `root_span_id` TEXT NOT NULL (16-char lowercase hex)
  - `received_at` TIMESTAMPTZ NOT NULL DEFAULT now()
  - `UNIQUE (provider, provider_event_id)`
- **`delivery_tasks`** (one row per fan-out target per event):
  - `id` UUID PRIMARY KEY
  - `event_id` UUID NOT NULL REFERENCES `webhook_events(id)` ON DELETE CASCADE
  - `target_name` TEXT NOT NULL (`orders-service` or `ledger-service`)
  - `target_url` TEXT NOT NULL
  - `status` TEXT NOT NULL (`pending`, `processing`, `succeeded`, `retrying`, `dead_letter`)
  - `attempt_count` INT NOT NULL DEFAULT 0
  - `max_attempts` INT NOT NULL DEFAULT 5
  - `version` INT NOT NULL DEFAULT 1 (for optimistic locking on manual admin replays/updates)
  - `next_attempt_at` TIMESTAMPTZ NOT NULL DEFAULT now()
  - `locked_until` TIMESTAMPTZ NULL
  - `last_error` TEXT NULL
  - `updated_at` TIMESTAMPTZ NOT NULL DEFAULT now()
  - Index on `(status, next_attempt_at)` for fast worker polling.
- **`delivery_attempts`** (audit log of every HTTP call):
  - `id` UUID PRIMARY KEY
  - `task_id` UUID NOT NULL REFERENCES `delivery_tasks(id)` ON DELETE CASCADE
  - `attempt_number` INT NOT NULL
  - `worker_id` TEXT NOT NULL (hostname/container ID of whichever replica claimed the job)
  - `span_id` TEXT NOT NULL
  - `http_status` INT NULL
  - `duration_ms` BIGINT NOT NULL
  - `error_message` TEXT NULL
  - `created_at` TIMESTAMPTZ NOT NULL DEFAULT now()

### 4. Core Concurrency, Idempotency & Retry Rules
1. **Webhook Ingestion (`POST /webhooks/{provider}`):**
   - Verify HMAC-SHA512 (`X-Paystack-Signature`) or HMAC-SHA256 (`X-Signature`) against `WEBHOOK_SECRET`. Return `401` on invalid signature.
   - Compute `payload_hash = sha256(raw_body)`.
   - Inside **one Postgres transaction**, attempt `INSERT INTO webhook_events ... ON CONFLICT (provider, provider_event_id) DO NOTHING`:
     - If `RowsAffected == 0`, query the existing row by `(provider, provider_event_id)`:
       - If `existing.payload_hash == payload_hash`: return `200 OK {"status":"duplicate_ignored","event_id":existing.id,"trace_id":existing.trace_id}`.
       - If `existing.payload_hash != payload_hash`: return `422 Unprocessable Entity {"error":"idempotency key reused with different payload"}`.
     - If `RowsAffected == 1`, insert two `delivery_tasks` rows (`orders-service` -> `http://orders-service:8000/fulfill-order` and `ledger-service` -> `http://ledger-service:8000/credit-wallet`) in the same transaction.
   - Emit root span (`service: "webhook-api"`, `operation: "webhook.receive"`) to Traced and return `202 Accepted {"event_id": "...", "trace_id": "..."}`.
2. **Competing Retry Workers (`webhook-worker`, 2 Replicas):**
   - Poll every `500ms`. Claim up to 10 due tasks (including expired leases where `status = 'processing' AND locked_until < now()`) using:
     ```sql
     WITH due AS (
       SELECT id FROM delivery_tasks
       WHERE (status IN ('pending', 'retrying') AND next_attempt_at <= now())
          OR (status = 'processing' AND locked_until < now())
       ORDER BY next_attempt_at ASC
       LIMIT 10
       FOR UPDATE SKIP LOCKED
     )
     UPDATE delivery_tasks t
     SET status = 'processing',
         attempt_count = t.attempt_count + 1,
         locked_until = now() + interval '30 seconds',
         updated_at = now()
     FROM due
     WHERE t.id = due.id
     RETURNING t.*;
     ```
   - When calling `target_url`, generate a new 16-hex `attempt_span_id` and pass headers:
     - `X-Trace-Id: <event.trace_id>`
     - `X-Parent-Span-Id: <attempt_span_id>`
     - `X-Idempotency-Key: <task.id>`
   - **Exponential Backoff + Jitter:** On non-2xx or network timeout (5s HTTP timeout), if `attempt_count < max_attempts`, set `status = 'retrying'` and `next_attempt_at = now() + (2^attempt_count seconds + random jitter 0..500ms)`. If `attempt_count >= max_attempts`, set `status = 'dead_letter'`.
3. **Inspection & Optimistic Admin Replay (`webhook-api`):**
   - `GET /health` and `GET /ready`
   - `GET /api/events` (list recent events + task statuses + `version`)
   - `GET /api/events/{id}` (event details + `delivery_tasks` + `delivery_attempts` showing which `worker_id` replica executed each attempt)
   - `POST /api/tasks/{task_id}/replay` (accepts `{"version": N}`, performs atomic optimistic update `WHERE id = $1 AND version = $2` setting `status = 'pending'`, `attempt_count = 0`, `version = version + 1`, `next_attempt_at = now()`; returns `409 Conflict` if `RowsAffected == 0`).

### 5. Traced Telemetry Integration (Exact Wire Contract)
Both Go (`engine/internal/adapters/traced`) and Python (`services/*/tracer.py`) must buffer spans in a background thread/goroutine and POST batches to `${TRACED_URL}/spans` with `Content-Type: application/json` and optional `X-API-Key: ${TRACED_API_KEY}` header (omitted when empty):
```json
{
  "spans": [
    {
      "trace_id": "32-char-lowercase-hex",
      "span_id": "16-char-lowercase-hex",
      "parent_span_id": "optional-16-char-hex",
      "service": "webhook-worker",
      "operation": "deliver.orders-service",
      "start_time": 1766770000000000000,
      "end_time": 1766770000120000000,
      "status": "ok",
      "tags": {"attempt": "1", "worker_id": "worker-1", "http.status": "200"}
    }
  ]
}
```
- Timestamps MUST be Unix nanoseconds (`int64`).
- In Python FastAPI (`orders-service` and `ledger-service`), write a reusable middleware/context manager that extracts `X-Trace-Id` and `X-Parent-Span-Id` from incoming headers, records a child span (`service: "orders-service"` / `"ledger-service"`), marks `status: "error"` on 5xx responses or exceptions, and flushes spans asynchronously.

### 6. Tests & One-Command Sabotage Drills
- Include Go unit and race tests (`go test -race ./...`) for HMAC verification, backoff math, payload-hash conflict detection, optimistic version conflict (`409`), and concurrent worker claiming.
- Add `Makefile` targets:
