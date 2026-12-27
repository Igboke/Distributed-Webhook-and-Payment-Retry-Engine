# Distributed Webhook & Payment Retry Engine

A fault-tolerant webhook ingestion and payment delivery engine: nginx → Go API → PostgreSQL
→ two competing Go worker replicas → two independent FastAPI targets, with idempotency at
every hop, optimistic admin replay, and end-to-end trace propagation into Traced.

```
                         host:8090 (rate limit 20 r/s, burst 40)
                                     │
                              ┌──────▼──────┐
                              │    nginx    │
                              └──────┬──────┘
                                     │ internal
        POST /webhooks/{provider}    │  GET /api/events, POST /api/tasks/{id}/replay
                         ┌───────────▼────────────┐        ┌────────────────────────┐
                         │      webhook-api       │───────▶│      webhook-db        │
                         │  HMAC verify, dedupe,  │        │  PostgreSQL 16         │
                         │  atomic fan-out, spans │        │  events / tasks /      │
                         └───────────┬────────────┘        │  attempts (internal)   │
                                     │ spans               └───────────▲────────────┘
                              ┌──────▼──────┐                        │ SKIP LOCKED claim,
                              │   Traced    │                 ┌──────┴──────────────┐
                              │ (external)  │◀─── spans ──────│  webhook-worker × 2 │
                              └──────▲──────┘                 └───┬─────────────┬───┘
                                     │ spans                      │ POST        │ POST
                                     │                    ┌───────▼──────┐ ┌────▼─────────┐
                                     └────────────────────│orders-service│ │ledger-service│
                                                          │  /fulfill-   │ │  /credit-    │
                                                          │   order      │ │   wallet     │
                                                          └──────────────┘ └──────────────┘
```

- **Go 1.26** core in a hexagonal (ports & adapters) layout, one binary with `api`,
  `worker`, `migrate`, and `healthcheck` subcommands. Only external dependency:
  `github.com/jackc/pgx/v5`.
- **Python 3.12 / FastAPI** targets with per-target idempotency guards and chaos injection.
- **PostgreSQL 16** is both the store and the queue (`FOR UPDATE SKIP LOCKED`), so the
  event row and its fan-out tasks commit atomically.
- **Traced** receives spans over its native `POST /spans` JSON contract; every payment is
  one trace: `webhook.receive` → `deliver.<target>` → target service span.

## Quickstart

Prerequisites: Docker Engine + Compose v2, the external `traced_traced` Docker network
(the Traced stack running, API at `http://localhost:8080`, console at
`http://localhost:8081`), and Go 1.26 for running tests on the host.

```bash
make up                    # creates .env from .env.example, builds, starts 6 services, waits for health
make simulate-payment      # signed webhook -> 202 -> both targets succeed -> trace tree verified
make simulate-duplicate    # 202, then 200 duplicate_ignored, then 422 for same ID + new payload
make simulate-chaos        # orders-service fails twice then succeeds; ledger-service runs exactly once
make simulate-deadletter   # 5 failures -> dead_letter -> stale replay 409 -> replay 200 -> success
make simulate-lease        # expired lease reclaimed + target idempotency prevents double effect
make logs                  # follow logs
make down                  # stop containers (keeps the webhook-pgdata volume)
```

`make up` checks that the `traced_traced` network exists and tells you how to start Traced
if it does not. All services are on the internal network; only nginx is published
(`localhost:8090`). `orders-service` and `ledger-service` are intentionally not published
to the host; the drills reach their `/chaos` and `/state` endpoints with
`docker compose exec`.

Traced runs locally in compatibility mode (`AUTH_ENABLED=false`), so no API key exists or
is needed and `TRACED_API_KEY` is empty — the exporters omit `X-API-Key` when it is empty
and add it automatically if you enable auth and set the key in `.env`.

## Try it by hand

```bash
# signed Paystack webhook (see scripts/simulate.py for the exact HMAC)
BODY='{"event":"charge.success","data":{"id":900001,"reference":"ref_1","amount":250000}}'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha512 -hmac 'whsec_dev_local_secret_change_me' | awk '{print $2}')
curl -i -X POST http://localhost:8090/webhooks/paystack \
  -H 'Content-Type: application/json' -H "X-Paystack-Signature: $SIG" -d "$BODY"
# -> 202 {"event_id":"…","trace_id":"…"}

curl -s http://localhost:8090/api/events?limit=5
curl -s http://localhost:8090/api/events/<event_id>
curl -s -X POST http://localhost:8090/api/tasks/<task_id>/replay \
  -H 'Content-Type: application/json' -d '{"version":1}'
```

## API

All responses are JSON. Errors have the shape `{"error":"message"}`. Unknown paths and
wrong methods also return JSON (404 / 405).

| Method & path | Purpose | Success | Errors |
|---|---|---|---|
| `POST /webhooks/{provider}` | Ingest a Paystack or Stripe webhook (`provider` = `paystack` or `stripe`) | `202 {"event_id","trace_id"}`; duplicate `200 {"status":"duplicate_ignored","event_id","trace_id"}` | 400 invalid payload / body; 401 invalid signature; 404 unknown provider; 413 body > 1 MiB; 422 `{"error":"idempotency key reused with different payload"}`; 500 |
| `GET /health` | Liveness | `200 {"status":"ok"}` | |
| `GET /ready` | Readiness (pings Postgres) | `200 {"status":"ready"}` | `503 {"error":"not ready"}` |
| `GET /api/events?limit=N` | Recent events with their tasks, newest first (default 20, max 100) | `200 {"events":[{…,"delivery_tasks":[…]}]}` | 400 invalid limit |
| `GET /api/events/{id}` | Event + tasks + delivery attempts (including `worker_id`) | `200 {"event":{…},"delivery_tasks":[…],"delivery_attempts":[…]}` | 400 invalid id; 404 event not found |
| `POST /api/tasks/{task_id}/replay` | Optimistic replay of one task; body `{"version":N}` | `200 {"task":{…}}` (status `pending`, `attempt_count` 0, `version` N+1) | 400 invalid id/version/body; 404 task not found; 409 `{"error":"version conflict"}` |

**Signature headers:** Paystack → `X-Paystack-Signature`, hex HMAC-SHA512 of the raw body
with `WEBHOOK_SECRET`. Stripe → `X-Signature`, hex HMAC-SHA256 (an optional case-insensitive
`sha256=` prefix is tolerated).

**Event identity:** Stripe uses string `id` + `type`. Paystack uses `event` as the type and
`data.id` (number or string) as the provider event ID, falling back to `data.reference`, then
top-level `id`. The raw body must be a JSON object.

**Task delivery headers** (worker → target): `X-Trace-Id`, `X-Parent-Span-Id`
(the attempt's span ID), `X-Idempotency-Key` (the delivery task UUID), plus `X-Event-Id`,
`X-Event-Type`, `X-Provider`.

## Why it is correct

### Two-headed ingestion idempotency

`payload_hash = sha256(raw body)`. In one transaction the API runs
`INSERT INTO webhook_events … ON CONFLICT (provider, provider_event_id) DO NOTHING`.
If the insert happened, both delivery tasks are inserted in the same transaction and the
API returns 202. If it conflicted, the existing row is read and its `payload_hash`
compared: equal → the same webhook retried → 200 with the **original** `event_id` and
`trace_id`; different → someone reused an event ID with new bytes → 422. Neither the
duplicate nor the conflict creates tasks or spans.

Why both heads? A unique key alone cannot distinguish a harmless provider retry from an
ID collision/attack. A hash alone cannot identify the same event across deliveries. The
pair gives the exact decision table the brief asks for, with the database constraint as
the single arbiter under concurrency.

### Concurrency control: row locks + leases + fences

Workers claim up to 10 due tasks per poll (every 500 ms) with a single statement: a
`FOR UPDATE SKIP LOCKED` CTE picks due `pending`/`retrying` rows and `processing` rows
whose 30-second lease has expired, then updates them to `status='processing'`,
`attempt_count = attempt_count + 1`, and a fresh `locked_until`. `SKIP LOCKED` means two
workers never block each other and never receive the same row.

A lease alone is not enough. If a worker hangs past its lease, or an operator replays a
task while a worker is still delivering it, the slow worker could overwrite newer state.
Every completion therefore carries the `(version, attempt_count)` it read at claim time
and the update is fenced:

```sql
UPDATE delivery_tasks SET … WHERE id=$1 AND status='processing' AND version=$2 AND attempt_count=$3
```

Zero rows → the outcome is stale (`applied=false`); the attempt audit row is still inserted
because the HTTP call really happened. Replay bumps `version` (`WHERE id=$1 AND
version=$2`, 409 on zero rows) and resets `attempt_count`; reclaiming an expired lease bumps
`attempt_count`; either fences out the old worker. Delivering the claimed batch
**concurrently** keeps the worst-case batch well inside the 30 s lease, and config enforces
`TARGET_HTTP_TIMEOUT (5s) < WORKER_TASK_TIMEOUT (20s) < WORKER_LEASE (30s)`.

### Retries and dead-letter

On any non-2xx, transport error, or 5 s timeout the task is retried with
`next_attempt_at = completed_at + 2^attempt_count seconds + uniform jitter(0..500 ms)`.
When `attempt_count >= max_attempts` (default 5) the task becomes `dead_letter` and is not
claimed automatically; `POST /api/tasks/{id}/replay` puts it back to `pending` for another
budget. Each target has its own task, so a failing `orders-service` never re-runs
`ledger-service`.

### End-to-end idempotency at the targets

The worker always sends the same `X-Idempotency-Key` (the task UUID) to the target. Each
FastAPI target requires the header (400 if absent), caches the successful response per key,
and replays it for repeats; failures are never cached. This covers the last duplicate
window — a worker crashes after the target committed but before the outcome was recorded,
the lease expires, another worker delivers again, and the target applies the effect once.
(The demo targets keep this cache in memory per process; see `TRADEOFFS.md`.)

### Shutdown and crash behaviour

- API: SIGTERM drains in-flight HTTP requests (bounded by `SHUTDOWN_TIMEOUT`, 10 s), then
  flushes spans and closes the pool. Readiness (`/ready`) pings the database.
- Worker: SIGTERM stops claiming and finishes the in-flight batch first. Each task runs
  under a detached 20 s timeout so a delivery is never cut off mid-flight during shutdown;
  if the process is SIGKILLed instead, the 30 s lease expires and another worker reclaims
  the task.
- Handler panics become logged JSON 500s; worker goroutine panics are recovered and record
  no outcome (the lease expires and the task retries).
- Telemetry is best-effort: spans buffer in memory and are POSTed asynchronously in
  batches; a full buffer or an unavailable Traced never blocks or fails a payment.

## Telemetry (Traced)

Every span follows the native Traced contract: `POST ${TRACED_URL}/spans`,
`Content-Type: application/json`, optional `X-API-Key` only when `TRACED_API_KEY` is
non-empty, timestamps in Unix **nanoseconds**, 32-hex trace IDs, 16-hex span IDs.

| Span | Service | Operation | Parent | Key tags |
|---|---|---|---|---|
| root | `webhook-api` | `webhook.receive` | none | `provider`, `event.type`, `event.id`, `fanout.targets` |
| worker attempt | `webhook-worker` | `deliver.orders-service` / `deliver.ledger-service` | root span | `attempt`, `worker_id`, `task.id`, `event.type`, `http.status`, `error` on failure |
| target request | `orders-service` / `ledger-service` | `POST /fulfill-order` / `POST /credit-wallet` | worker attempt span | `http.method`, `http.route`, `http.status`, `idempotency.key`, `error` on 5xx/exception |

The Go exporter batches up to 64 spans or flushes within ~1 s (via a 0.05 s collection
window after the first span), with a 2048-span buffer. The Python services use an
equivalent daemon-thread exporter (`services/*/tracer.py`) and a pure-ASGI middleware that
extracts `X-Trace-Id` / `X-Parent-Span-Id`, skips `/health`, and marks 5xx responses and
exceptions as `error`. View traces in the Traced console (`http://localhost:8081`) or via
the API (`curl http://localhost:8080/traces/<trace_id>`).

## Sabotage drills (`make simulate-*`)

| Target | What it proves |
|---|---|
| `make simulate-payment` | Signed webhook → 202; both targets succeed once; the full 5-span trace tree is verified in Traced (root → two worker spans → two target spans, correct parents). |
| `make simulate-duplicate` | Exact retry → 200 `duplicate_ignored` with the original IDs; same event ID + changed payload → 422 with the brief's exact message; still exactly 2 delivery tasks. |
| `make simulate-chaos` | `orders-service` `fail_next_n=2`: attempts 1–2 get 503, attempt 3 succeeds; gaps show backoff increasing (~2 s then ~4 s + jitter); `ledger-service` has exactly 1 attempt and 1 credit; failed attempts did not apply the order effect. |
| `make simulate-deadletter` | `orders-service` `fail_next_n=5` → `dead_letter` after 5 attempts; replay with a stale version → 409; replay with the current version → 200 (pending, version+1, attempt_count 0) → succeeds; the ledger is not re-run and still has one credit. |
| `make simulate-lease` | A task is put in `processing` with an expired lease; a worker reclaims it (`attempt_count` → 2, version unchanged) and delivers again; the target returns its cached idempotent response, so the business effect still increases by exactly 1. |

Chaos can also be driven manually inside a service container:

```bash
docker compose exec -T orders-service python3 -c 'import urllib.request; print(urllib.request.urlopen(urllib.request.Request("http://127.0.0.1:8000/chaos", data=b"{\"fail_next_n\":2}", headers={"Content-Type":"application/json"}, method="POST")).read().decode())'
```

`/chaos` accepts a partial JSON object with any of `fail_next_n` (int ≥ 0 → 503 for the
next N requests), `error_rate` (0..1 → 500), `latency_ms` (≥ 0); `GET /chaos` reads it,
`POST /chaos/reset` clears it, and `GET /state` shows counters.

## Configuration

Copy `.env.example` to `.env` (the `Makefile` does it on `make up`). Compose builds
`DATABASE_URL` from `POSTGRES_*`.

| Variable | Default | Used by | Notes |
|---|---|---|---|
| `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB` | `webhook` | db, api, worker | Compose interpolation |
| `WEBHOOK_SECRET` | dev value in `.env.example` | api, drills | required, fail-fast if empty |
| `TRACED_URL` | `http://api:8080` | api, worker, targets | absolute http(s) URL, required |
| `TRACED_API_KEY` | empty | api, worker, targets | `X-API-Key` omitted when empty |
| `WEBHOOK_URL` | `http://localhost:8090` | `scripts/simulate.py` | host-side base URL |
| `TRACED_PUBLIC_URL` | `http://localhost:8080` | `scripts/simulate.py` | host-side Traced API |
| `HTTP_ADDR` | `:8080` | api | internal only |
| `DB_MAX_CONNS` | `10` | api, worker, migrate | pool size |
| `ORDERS_TARGET_URL` / `LEDGER_TARGET_URL` | `http://orders-service:8000/fulfill-order` / `http://ledger-service:8000/credit-wallet` | api | written onto tasks |
| `TARGET_HTTP_TIMEOUT` | `5s` | worker | must be `< WORKER_TASK_TIMEOUT` |
| `MAX_ATTEMPTS` | `5` | api | copied onto new tasks |
| `SHUTDOWN_TIMEOUT` | `10s` | api | HTTP drain timeout |
| `WORKER_ID` | hostname | worker | recorded in `delivery_attempts.worker_id` |
| `WORKER_BATCH_SIZE` | `10` | worker | 1..10 |
| `WORKER_POLL_INTERVAL` | `500ms` | worker | idle poll delay |
| `WORKER_LEASE` | `30s` | worker | must be `> WORKER_TASK_TIMEOUT` |
| `WORKER_TASK_TIMEOUT` | `20s` | worker | detached per-task context |
| `LOG_LEVEL` | `info` | all | `debug`/`info`/`warn`/`error` |

Invalid configuration fails at startup with every problem listed (e.g.
`engine worker: invalid worker configuration: TRACED_URL is required; …`).

## Tests

```bash
make test                # go test ./...            (unit tests; Postgres tests skip)
make test-race           # go test -race ./...      (required race tests)
make test-integration    # throwaway postgres:16-alpine + go test -race -count=1 -v ./...
make vet                 # go vet ./...
```

What is covered:

- **Domain (pure):** Paystack SHA-512 / Stripe SHA-256 verification (including
  `sha256=` prefix, wrong secret, tampered body, malformed hex), payload hashing, provider
  payload extraction (raw-number ID preservation, fallbacks, invalid shapes), backoff math
  and dead-letter boundary, task defaults/status helpers, ID validators.
- **Application (fakes, `-race`):** ingest decision table (created / duplicate / conflict,
  no span for duplicate/conflict, signature checked before parsing), worker success /
  retry / dead-letter with exact `next_attempt_at`, concurrent batch delivery, panic
  isolation, immediate second claim when a batch was full, graceful cancel, stale-fence
  audit, replay validation, list limit clamping.
- **Adapters:** HTTP contract (every status/body in the brief, 404/405 JSON, 413, strict
  replay body parsing, security headers, panic → 500 recovery, request logging); Traced
  wire format, batching, optional API key, overflow drops, flush on close; delivery client
  headers, timeout, no redirects, body cap; config loaders/invariants; system ID/jitter.
- **PostgreSQL integration (real Postgres 16, `-race`):** migrations (idempotent,
  concurrent-safe, checksum drift), ingest created/duplicate/conflict/cross-provider,
  atomic rollback when a task insert fails, 8 concurrent identical ingests → one winner,
  claim ordering/limit/leases/stale expiry, 4 concurrent claimers over 40 tasks → each
  claimed exactly once, record success/retry/dead-letter, fencing after replay and after
  lease reclaim, optimistic replay (wrong version, missing task, concurrent 8 → 1 winner),
  list/detail reads, CHECK constraints and cascade deletes.

## Project structure

```
.
├── docker-compose.yml         # project webhook-engine; 6 services; internal + traced_traced
├── Makefile                   # up, down, logs, test, test-race, test-integration, simulate-*
├── .env.example               # POSTGRES_*, TRACED_URL, TRACED_API_KEY, WEBHOOK_SECRET, tuning
├── nginx/nginx.conf           # rate limit 20 r/s burst 40, proxy headers, JSON 429/413/502
├── scripts/simulate.py        # stdlib-only drill runner (payment, duplicate, chaos, deadletter, lease)
├── engine/                    # Go binary: api | worker | migrate | healthcheck
│   ├── Dockerfile
│   ├── cmd/engine/main.go     # composition root (the only place adapters are wired)
│   └── internal/
│       ├── domain/            # pure types + rules (HMAC, extraction, backoff, errors)
│       ├── ports/             # interfaces owned by the core
│       ├── app/               # ReceiverService, DispatcherWorker, ReplayService, InspectionService
│       ├── config/            # env parsing + invariants
│       └── adapters/
│           ├── postgres/      # migrations + repository (claim SQL, fencing)
│           ├── httpapi/       # routes, middleware, DTOs, error mapping
│           ├── traced/        # buffered async span exporter
│           ├── httpdelivery/  # downstream HTTP client
│           └── system/        # clock, crypto IDs, jitter
└── services/
    ├── orders-service/        # FastAPI: POST /fulfill-order, /chaos, /state, /health + tracer.py
    └── ledger-service/        # FastAPI: POST /credit-wallet, /chaos, /state, /health + tracer.py
```

## Tradeoffs and limitations

`TRADEOFFS.md` has the concise engineering tradeoffs (≤ 800 words). The main operational
limitations to know:

- **Target idempotency state is in memory** (per container, lost on restart, not shared
  between replicas). Production would use a shared store (e.g. Postgres/Redis table keyed
  by idempotency key with TTL).
- **No auth on `/api/*`** (inspection and replay). The API is only exposed through nginx on
  localhost; production needs authentication, authorisation, and an audit actor.
- **One shared `WEBHOOK_SECRET`** for both providers, and no timestamp/replay window beyond
  provider event-ID dedupe (the brief fixes plain body HMAC).
- **Payload fingerprint is over raw bytes**, so the same semantic JSON with different
  whitespace is a 422 conflict, not a duplicate. Providers normally retry identical bytes.
- **Spans are best-effort** (buffered, dropped when full or when Traced is unavailable).
- **Data grows without bound**; add retention/archival in production.
- **Replay 404 vs 409:** non-existent task IDs return 404; existing tasks with a different
  version return 409 (the brief's "0 rows → 409" rule refined by an existence check).
- Traced runs in compatibility mode locally; enabling its auth mode only requires setting
  `TRACED_API_KEY`.
