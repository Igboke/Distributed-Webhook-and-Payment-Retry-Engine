# Distributed Webhook & Payment Retry Engine

A production-shaped, fault-tolerant webhook ingestion and payment delivery engine:

- **Go 1.26 core** in a hexagonal (ports & adapters) architecture, one binary with `api`,
  `worker`, `migrate`, and `healthcheck` subcommands, and a single third-party dependency
  (`github.com/jackc/pgx/v5`).
- **PostgreSQL 16** as the transactional store and queue: one transaction records the
  webhook event and fans out one delivery task per target; competing workers claim work with
  `FOR UPDATE SKIP LOCKED`, leases, and fencing.
- **Redis 7** as a shared idempotency coordination/cache layer for the two FastAPI targets,
  with **PostgreSQL effect ledgers as the durable correctness backstop** so a Redis flush
  or outage cannot double-apply an order or wallet credit.
- **Two independent FastAPI targets** (`orders-service`, `ledger-service`), each with its
  own idempotency guard and deterministic chaos controls.
- **Traced** end-to-end tracing: `webhook.receive` → `deliver.<target>` → target request,
  plus W3C `traceparent` propagation alongside the brief's trace headers.
- **Prometheus metrics** on internal-only listeners, a **stdlib load probe**, **CI/CD**
  with GitHub Actions and GHCR image publishing, and an embedded **OpenAPI** contract.

```
                         host:8090 (rate limit 20 r/s, burst 40)
                                     │
                              ┌──────▼──────┐
                              │    nginx    │  JSON access log, JSON 429/413/502
                              └──────┬──────┘
                                     │ internal
        POST /webhooks/{provider}    │  GET /api/events, POST /api/tasks/{id}/replay
                         ┌───────────▼────────────┐       pg_notify      ┌────────────────────┐
                         │      webhook-api       │─────────────────────▶│    webhook-db      │
                         │  HMAC verify, dedupe,  │◀─────────────────────│  PostgreSQL 16     │
                         │  atomic fan-out, spans │   events/tasks/      │  named volume      │
                         └───────────┬────────────┘   attempts           └─────────▲──────────┘
                                     │ spans                                      │ SKIP LOCKED
                              ┌──────▼──────┐                                     │ + LISTEN
                              │   Traced    │      ┌───────────────────────┐      │
                              │ (external)  │◀─────│  webhook-worker × 2   │──────┘
                              └──────▲──────┘      │  claim, deliver, back │
                                     │ spans       │  off, circuit breaker │
                                     │             └──────┬─────────┬──────┘
                              ┌──────┴─────────────────────▼──┐   ┌──▼──────────────────┐
                              │          orders-service        │   │   ledger-service    │
                              │  POST /fulfill-order           │   │  POST /credit-wallet│
                              │  Redis reservation/cache       │   │  Redis reservation  │
                              │  └─▶ Postgres orders ledger    │   │  └─▶ Postgres ledger│
                              └───────────────┬────────────────┘   └──────────┬──────────┘
                                              │                               │
                                       ┌──────▼──────┐                        │
                                       │ webhook-    │────────────────────────┘
                                       │ redis (AOF) │  shared idempotency keys
                                       └─────────────┘
```

Compose project name: `webhook-engine`. Compose services: `nginx`, `webhook-db`,
`webhook-redis`, `webhook-api`, `webhook-worker` (`deploy.replicas: 2`),
`orders-service`, `ledger-service` (8 containers total). Only nginx publishes a host port
(`8090`); PostgreSQL, Redis, the Go API/workers, targets, and metrics listeners live on the
internal network. Traced joins through the external `traced_traced` network.

---

## What it guarantees

| Guarantee | Mechanism |
|---|---|
| No lost accepted webhook | Event row + both fan-out tasks commit in one PostgreSQL transaction; `202` is returned only after commit. |
| Provider retries/conflicts are distinguished | Unique `(provider, provider_event_id)` + raw-body SHA-256 fingerprint. Same hash → `200 duplicate_ignored`; different hash → `422`; no extra tasks/spans on either. |
| Competing workers never claim the same live task | Single two-branch `FOR UPDATE SKIP LOCKED` claim, 30 s lease, 5 s HTTP timeout < 20 s task timeout < 30 s lease, concurrent batches ≤ 10. |
| Slow/crashed workers cannot overwrite newer state | Completion is fenced on `(status='processing', version, attempt_count)`; admin replay bumps `version`, lease reclaim bumps `attempt_count`; stale audit rows are still recorded because the HTTP call happened. |
| Delivery is at-least-once, effects are at-most-once | Stable `X-Idempotency-Key` (task UUID) + Redis shared reservation/cache + durable PostgreSQL effect ledger with stored responses. |
| Temporary target outages do not hammer the target | Retry only transient failures (5xx/408/429/transport); non-retryable 4xx dead-letter immediately; respect `Retry-After` (seconds or HTTP-date, capped at 5 min); per-target circuit breaker defers tasks without consuming attempt budget. |
| Operators can safely redeliver | `POST /api/tasks/{id}/replay` uses optimistic `version`; concurrent or stale replays get `409`, missing tasks `404`; replay only resets that target's task. |
| Telemetry cannot slow or fail payments | Bounded asynchronous span exporters (2048 buffer), Prometheus counters/gauges, scrape-time queue stats; full buffers/outages drop and are counted. |
| Operations are repeatable | Embedded forward-only migrations with checksum drift detection + advisory lock; tests with race detector, real Postgres 16, Redis, and target pytest suites; CI/CD with image scans + GHCR publishing. |

---

## Quickstart

Prerequisites:

- Docker Engine + Compose v2.
- The external Traced stack running on the `traced_traced` Docker network (API at
  `http://localhost:8080`, console at `http://localhost:8081`; in this environment that is
  `/home/daniel/traced`).
- Go **1.26.12+** (latest 1.26 patch; CI tracks `1.26.x` and govulncheck gates stdlib fixes)
  and Python 3.12 for host-side tests/lint (drills only need Python 3 stdlib).

```bash
make up                    # creates .env from .env.example, builds, starts 7 services, waits for health
make ps                    # shows both worker replicas and all healthchecks
make simulate-payment      # signed webhook -> 202 -> both targets succeed -> trace tree verified
make simulate-duplicate    # 202, then 200 duplicate_ignored, then 422 for same ID + new payload
make simulate-chaos        # orders fails twice then succeeds (2s/4s backoff); ledger runs exactly once
make simulate-deadletter   # 5 failures -> dead_letter -> stale replay 409 -> replay 200 -> success
make simulate-lease        # expired lease reclaimed; target idempotency keeps effect delta = 1
make logs                  # follow logs
make down                  # stop containers (keeps webhook-pgdata and webhook-redis-data)
```

`make up` checks that the `traced_traced` network exists and prints how to start Traced if
it does not. The first `make up` creates `.env` from `.env.example`; override the dev
`WEBHOOK_SECRET` in any shared environment.

Useful extras:

```bash
make loadtest              # stdlib load/latency probe: 40 signed webhooks at 10/s, then settle
make explain               # EXPLAIN (ANALYZE, BUFFERS) for queue claim/stats + index inventory
make metrics               # Prometheus text from the API's internal :9091/metrics listener
make openapi               # fetch the embedded OpenAPI contract through nginx
```

Traced runs locally in compatibility mode (`AUTH_ENABLED=false`), so no API key exists or
is needed and `TRACED_API_KEY` is empty. Exporters omit `X-API-Key` when it is empty and add
it automatically when you enable auth and set the key in `.env`.

### Reset local state

```bash
make down
docker volume rm webhook-engine_webhook-pgdata webhook-engine_webhook-redis-data
make up
```

Removing only the Redis volume is a safe drill: target effects survive in PostgreSQL and
the next duplicate is replayed from the effect ledger and repopulated into Redis.

---

## Try it by hand

```bash
# Signed Paystack webhook (see scripts/simulate.py for exact HMAC handling)
BODY='{"event":"charge.success","data":{"id":900001,"reference":"ref_1","amount":250000}}'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha512 -hmac 'whsec_dev_local_secret_change_me' | awk '{print $2}')
curl -i -X POST http://localhost:8090/webhooks/paystack \
  -H 'Content-Type: application/json' -H "X-Paystack-Signature: $SIG" -d "$BODY"
# -> 202 {"event_id":"…","trace_id":"…"}

curl -s http://localhost:8090/api/events?limit=5
curl -s http://localhost:8090/api/events/<event_id>
curl -s -X POST http://localhost:8090/api/tasks/<task_id>/replay \
  -H 'Content-Type: application/json' -d '{"version":1}'
curl -s http://localhost:8090/openapi.yaml
```

Chaos controls are reachable inside the internal network (the drills use
`docker compose exec`); the targets are deliberately not published to the host:

```bash
docker compose exec -T orders-service python3 -c 'import urllib.request; print(urllib.request.urlopen(urllib.request.Request("http://127.0.0.1:8000/chaos", data=b"{\"fail_next_n\":2}", headers={"Content-Type":"application/json"}, method="POST")).read().decode())'
docker compose exec -T orders-service python3 -c 'import urllib.request; print(urllib.request.urlopen("http://127.0.0.1:8000/state").read().decode())'
```

`/chaos` accepts a partial JSON object: `fail_next_n` (int ≥ 0 → 503 for the next N new
keys), `error_rate` (0..1 → 500), `latency_ms` (≥ 0). `GET /chaos` reads it,
`POST /chaos/reset` clears it.

---

## API

All API responses are JSON. Errors use the brief's compact contract
`{"error":"message"}` (RFC 9457 problem details would change that required shape, so it is
not adopted; see `TRADEOFFS.md`). Unknown paths and wrong methods also return JSON 404/405. The
full machine-readable contract is embedded and served at **`GET /openapi.yaml`**; it documents
every route, status, header, and DTO below.

| Method & path | Purpose | Success | Errors |
|---|---|---|---|
| `POST /webhooks/{provider}` | Verify, dedupe, and fan out a Paystack/Stripe webhook | `202 {"event_id","trace_id"}`; duplicate `200 {"status":"duplicate_ignored","event_id","trace_id"}` | 400 invalid body/payload; 401 invalid/missing signature; 404 unknown provider; 413 body > 1 MiB; 422 hash conflict; 429 nginx rate limit; 500 |
| `GET /health` | API liveness | `200 {"status":"ok"}` | |
| `GET /ready` | Readiness (pings PostgreSQL) | `200 {"status":"ready"}` | `503 {"error":"not ready"}` |
| `GET /api/events?limit=N` | Recent events with tasks, newest first (default 20, max 100) | `200 {"events":[{…,"delivery_tasks":[…]}]}` | 400 invalid limit |
| `GET /api/events/{id}` | Event + tasks + immutable delivery attempts (`worker_id`, `span_id`, `http_status`, `error_message`, …) | `200 {"event":{…},"delivery_tasks":[…],"delivery_attempts":[…]}` | 400 invalid id; 404 event not found |
| `POST /api/tasks/{task_id}/replay` | Optimistic redelivery of one task; body `{"version":N}` | `200 {"task":{…}}` (`pending`, `attempt_count=0`, `version=N+1`, immediate `next_attempt_at`) | 400 invalid id/version/body; 404 task not found; 409 `{"error":"version conflict"}` |
| `GET /openapi.yaml` | Embedded OpenAPI 3.0.3 contract | `200 application/yaml` | 405 wrong method |
| `GET /metrics` (separate `:9091`) | Prometheus text exposition (not proxied by nginx) | `200 text/plain; version=0.0.4` | 405 |

**Signatures**

- Paystack: `X-Paystack-Signature` = hex HMAC-SHA512 of the raw request body with
  `WEBHOOK_SECRET`.
- Stripe: `X-Signature` = hex HMAC-SHA256; an optional case-insensitive `sha256=` prefix is
  accepted. Constant-time comparisons are used for both.
- Verification happens before payload parsing or persistence.

**Provider metadata**

- Stripe: top-level string `id` (provider event ID) and `type` (event type).
- Paystack: top-level `event` (type), identifier from `data.id` (number or string), then
  `data.reference`, then top-level `id`. Large numeric IDs keep their exact digits.
- Raw body must be a JSON object. `payload_hash = sha256(exact raw bytes)`; whitespace
  changes therefore count as a conflict if the same provider event ID is reused.

**Worker → target headers**

| Header | Value |
|---|---|
| `X-Trace-Id` | 32-hex trace ID |
| `X-Parent-Span-Id` | the worker attempt's 16-hex span ID |
| `Traceparent` | W3C `00-<trace_id>-<attempt_span_id>-01` |
| `X-Idempotency-Key` | delivery task UUID (stable across all attempts/replays) |
| `X-Event-Id`, `X-Event-Type`, `X-Provider` | context for targets/debugging |
| `Content-Type: application/json` | raw provider payload |

---

## How it works

### 1. Ingestion: one transaction, two idempotency heads

`ReceiverService` validates configuration at startup, verifies HMAC, extracts the provider
event ID/type, and builds the event plus one pending task per configured target. The
PostgreSQL adapter then runs:

1. `INSERT INTO webhook_events … ON CONFLICT (provider, provider_event_id) DO NOTHING`.
2. If zero rows: `SELECT` the existing row in the same transaction and compare
   `payload_hash` — equal → duplicate with original `event_id`/`trace_id`; different →
   `422 idempotency key reused with different payload`. No new tasks or spans.
3. If inserted: insert both tasks in the same transaction, emit `pg_notify('webhook_tasks','')`
   in the same transaction, and commit.

The hash distinguishes a harmless provider retry from an ID reused with new bytes; the
unique key distinguishes one event across deliveries. Both live in the database constraint,
so concurrent identical deliveries produce exactly one winner. The root
`webhook.receive` span is recorded only after a created event commits.

### 2. Queue claim, leases, and fencing

```sql
WITH due_pending AS (
    SELECT id, next_attempt_at
    FROM delivery_tasks
    WHERE status IN ('pending', 'retrying') AND next_attempt_at <= now()
    ORDER BY next_attempt_at ASC, id ASC
    LIMIT $1
    FOR UPDATE SKIP LOCKED
),
due_expired AS (
    SELECT id, next_attempt_at
    FROM delivery_tasks
    WHERE status = 'processing' AND locked_until IS NOT NULL AND locked_until < now()
    ORDER BY locked_until ASC, id ASC
    LIMIT $1
    FOR UPDATE SKIP LOCKED
),
candidates AS (
    SELECT id, next_attempt_at FROM due_pending
    UNION ALL
    SELECT id, next_attempt_at FROM due_expired
),
due AS (
    SELECT id, next_attempt_at FROM candidates
    ORDER BY next_attempt_at ASC, id ASC
    LIMIT $1
),
claimed AS (
    UPDATE delivery_tasks t
    SET status = 'processing',
        attempt_count = t.attempt_count + 1,
        locked_until = now() + make_interval(secs => $2),
        updated_at = now()
    FROM due WHERE t.id = due.id
    RETURNING t.*
)
SELECT … FROM claimed JOIN webhook_events …
```

- `SKIP LOCKED` gives each worker a disjoint batch without waiting.
- Each branch feeds a partial index (`0002_queue_indexes.sql`):
  `(next_attempt_at, id) WHERE status IN ('pending','retrying')` and
  `(locked_until, id) WHERE status = 'processing'`. The brief's
  `(status, next_attempt_at)` index remains.
- `version` is intentionally untouched by claims; it is the admin replay token. The worker
  fence uses `(version, attempt_count)` captured at claim time.
- Claimed tasks are delivered **concurrently** (batch size ≤ 10 = concurrency). Config
  validates `TARGET_HTTP_TIMEOUT (5s) < WORKER_TASK_TIMEOUT (20s) < WORKER_LEASE (30s)`,
  so a live claim is never reclaimed while in flight.
- `RecordAttempt` always writes the immutable `delivery_attempts` row (for real HTTP calls),
  then updates the task only when
  `id = $1 AND status = 'processing' AND version = $2 AND attempt_count = $3`.
  Zero rows means stale result fenced; the audit still proves the call happened.
- Replay bumps `version`, resets `attempt_count=0`, and publishes `pg_notify`. Expired
  lease reclaim increments `attempt_count`; either fences an older worker.

### 3. Retry policy, error classification, `Retry-After`

| Failure | Retryable? | Outcome |
|---|---|---|
| 2xx | — | `succeeded` |
| 408, 429, 5xx | Yes | Retry until `attempt_count >= max_attempts`, then `dead_letter` |
| Other 3xx/4xx (e.g. 400, 401, 404, 422) | No | `dead_letter` immediately (does not burn the remaining budget) |
| Transport error / 5 s timeout | Yes | Retry with backoff |
| Circuit open | — | Deferred (no HTTP call, no attempt consumed, no audit row) |

Transient delay: `max(local 2^attempt_count seconds + jitter 0..500ms)` or a downstream
`Retry-After` hint when present (integer delta-seconds or HTTP-date), capped at 5 minutes.
The target's in-progress/idempotency-busy responses return `503` + `Retry-After: 1`; chaos
failures intentionally omit it so drills demonstrate the exponential schedule
(≈2 s, 4 s, 8 s, 16 s).

### 4. Per-target circuit breaker

Each worker replica keeps a small in-process breaker per target (`CIRCUIT_FAILURE_THRESHOLD`
default 5, `CIRCUIT_COOLDOWN` default 10 s):

- closed → open after threshold consecutive transient failures;
- open → calls are short-circuited; the task is recorded as a **skipped deferral**:
  `status='retrying'`, `attempt_count` is decremented (claim increment undone),
  `next_attempt_at = openUntil`; no audit row and no worker span;
- after cooldown → half-open, exactly one probe is allowed; other callers are deferred by
  1 s without consuming an attempt;
- probe success closes and resets; failed probe reopens immediately; a permanent 4xx closes
  the breaker because the target is reachable and deliberately rejecting.

Breaker state is per replica (correctness never depends on it). Prometheus exposes
`webhook_circuit_state{target}` (1 closed / 0.5 half-open / 0 open) and
`webhook_delivery_deferred_total`.

### 5. Target idempotency: Redis + PostgreSQL (the important part)

Both FastAPI targets implement the same guard for their endpoint (`/fulfill-order` and
`/credit-wallet`):

- `X-Idempotency-Key` is required (400 if missing or > 200 chars); invalid JSON → 400.
- `request_hash = sha256(raw body)`.
- **Redis is the shared coordination/cache layer.** One atomic Lua script inspects the hash
  `webhook-engine:<service>:idem:<key>`:
  - absent → create `state=in_progress`, `request_hash`, unique `token`, TTL
    `IDEMPOTENCY_LOCK_TTL_MS` (30 s) → proceed;
  - same hash + `state=done` → replay cached status/body with
    `X-Idempotency-Replayed: true` and `X-Idempotency-Store: redis`;
  - different hash → `422 idempotency key reused with different payload`;
  - same hash + `state=in_progress` → `503 {"error":"… in progress","retryable":true}` +
    `Retry-After: 1` (the worker retries instead of double-applying).
- **PostgreSQL is the durable effect ledger.** The business effect and its JSON response are
  written in **one transaction** keyed by the primary key `idempotency_key`:
  `INSERT … ON CONFLICT (idempotency_key) DO NOTHING RETURNING …`. The winner applies chaos
  checks, computes the effect/count/sum, stores the response, and commits. A loser waits on
  the unique insert and then replays the committed response; a rolled-back winner lets the
  loser insert and do the work. A SHA-256 mismatch at this layer is also `422`.
- On success, the owner token converts the Redis reservation into `state=done` with TTL
  `IDEMPOTENCY_TTL_SECONDS` (default 24 h) and the serialized response. Only the matching
  token can complete/release.
- **Failures are never cached.** Chaos failures roll back the transaction and release the
  Redis reservation (delete only if the token matches), so a retry does real work and replays
  never consume `fail_next_n`.
- **Redis outage/flush is survivable.** If Redis is unreachable, requests proceed with the
  PostgreSQL ledger (header `X-Idempotency-Store: postgres`) and responses still replay exactly
  once. If Redis loses data after an effect committed, the next request reserves anew, hits
  the PostgreSQL conflict, replays the stored response, and repopulates Redis.
- Redis runs with `appendonly yes`, `appendfsync everysec`, `maxmemory-policy noeviction`
  (idempotency keys must not be evicted), and its own named volume `webhook-redis-data`.

This closes the classic duplicate window: a worker can crash after a target committed but
before Go recorded the outcome; after lease expiry another worker retries with the same key,
and the target returns the stored response with no second order/credit. The effect counters
used by drills (`orders_processed`, `credits_applied`, `total_amount`) come from the durable
PostgreSQL ledger, not process memory.

`GET /state` reports effect totals, key counts from PostgreSQL, Redis health, replay/failure
counters, chaos settings, and recent references. `GET /health` requires PostgreSQL and reports
`"redis":"ok"` or `"redis":"degraded"` (fallback mode stays ready). `GET /metrics` exposes
`target_requests_total`, `target_request_duration_seconds`,
`target_idempotency_replays_total{store}`, `target_idempotency_conflicts_total`,
`target_idempotency_fallbacks_total`, `target_chaos_failures_total`, `target_effects_total`,
and `target_redis_up`.

### 6. Shutdown, crashes, and failure containment

- **API:** SIGTERM drains in-flight HTTP requests (bounded by `SHUTDOWN_TIMEOUT`, 10 s),
  flushes spans, closes PostgreSQL and the metrics listener. `/ready` pings PostgreSQL.
- **Worker:** SIGTERM stops claiming, finishes the in-flight batch, then exits. Each task
  runs under a detached 20 s timeout so shutdown cannot cut a delivery mid-flight. If the
  process is SIGKILLed, the 30 s lease expires and another worker reclaims.
- Handler panics become logged JSON 500s. Worker goroutine panics are recovered, do not
  write an outcome (the lease recovers the task), and still count toward the breaker so a
  half-open probe cannot stay stuck.
- Telemetry is best-effort: bounded queues, batched async export, drops counted; Traced
  being slow/down never blocks or fails a payment.
- Listener errors (`LISTEN` connection failure) reconnect with backoff; the 500 ms poll is
  the durable fallback and no task depends on a notification.

---

## Telemetry

### Traced spans (native wire contract + W3C)

Every span follows Traced's JSON contract: `POST ${TRACED_URL}/spans`,
`Content-Type: application/json`, optional `X-API-Key` only when `TRACED_API_KEY` is
non-empty, Unix **nanosecond** timestamps, 32-hex trace IDs, 16-hex span IDs.

| Span | Service | Operation | Parent | Tags |
|---|---|---|---|---|
| root | `webhook-api` | `webhook.receive` | none | `provider`, `event.type`, `event.id`, `fanout.targets` |
| worker attempt | `webhook-worker` | `deliver.orders-service` / `deliver.ledger-service` | root span | `attempt`, `max_attempts`, `task.outcome` (`succeeded`/`retrying`/`dead_letter`), `worker_id`, `task.id`, `event.type`, `http.status`, `failure.class` (`transient`/`permanent`), `retry.after_ms`, `error` on failure |
| target request | `orders-service` / `ledger-service` | `POST /fulfill-order` / `POST /credit-wallet` | worker attempt span | `http.method`, `http.route`, `http.status`, `idempotency.key`, `error` on 5xx/exception |

- Go exporter: batch up to 64 spans, flush within ~1 s (50 ms collection window after the
  first span), 2048-span buffer, 5 s HTTP timeout, optional API key.
- Python services: equivalent daemon-thread exporter (`services/*/tracer.py`) and a pure-ASGI
  middleware that prefers valid `X-Trace-Id`/`X-Parent-Span-Id`, falls back to W3C
  `traceparent`, skips `/health`, and marks 5xx/exceptions as `error`.
- Worker → target sends both the brief headers and `Traceparent`. View spans in the Traced
  console (`http://localhost:8081`) or `curl http://localhost:8080/traces/<trace_id>`.
- **Sampling** is intentionally left to Traced/a collector: the services export every span
  (bounded queues, drops counted), because naive per-span sampling would break parent chains.
  Head/tail sampling belongs where the whole trace is visible.

**Reading trace status correctly**

Traced marks a **trace** `error` if any span in it is `error`, while the root span itself
stays `ok` when ingestion succeeded. A payment that failed twice (503 attempts 1–2, both
genuinely `error`) and succeeded on attempt 3 therefore shows: root `webhook.receive=ok`,
trace-level `error`, trace duration spanning ingestion → final retry. That is correct for
failure visibility and alerting on transient target failures, but it is **not** the business
outcome. Use `delivery_tasks.status` (`succeeded` vs `dead_letter`), `webhook_delivery_*`
metrics, or the `task.outcome` span tag to distinguish recovered retries from permanent
failures. Alert on `dead_letter` growth / oldest due age, not on every trace with an error
span. The trace-only error flag is kept because downgrading failed attempts to `ok` would
hide real target failures.

### Prometheus metrics

Engine metrics are exposed on each engine process's **internal-only** listener
(`METRICS_ADDR`, default `:9091`, path `/metrics`; Compose never publishes it). Scrape via
the internal network/Prometheus or `make metrics` for the API.

| Metric | Type | Labels / meaning |
|---|---|---|
| `webhook_http_requests_total` | counter | `method`, `route` (bounded mux pattern or `unmatched`), `status` |
| `webhook_http_request_duration_seconds` | histogram | `method`, `route` |
| `webhook_ingest_total` | counter | `provider`, `result` (`created`/`duplicate`/`hash_conflict`) |
| `webhook_delivery_attempts_total` | counter | `target`, `outcome` (`succeeded`/`retrying`/`dead_letter`) |
| `webhook_delivery_duration_seconds` | histogram | `target` |
| `webhook_delivery_deferred_total` | counter | `target` (circuit-open skips) |
| `webhook_circuit_state` | gauge | `target`: 1 closed, 0.5 half-open, 0 open |
| `webhook_queue_tasks` | gauge | `status` (scrape-time query) |
| `webhook_queue_due_tasks` | gauge | due now including expired leases |
| `webhook_queue_oldest_due_seconds` | gauge | age of oldest due task |
| `webhook_traced_spans_dropped` | gauge | Traced exporter drops |
| `go_goroutines` | gauge | runtime goroutines |

Suggested alerts: `webhook_queue_oldest_due_seconds > 30`, sustained
`webhook_queue_due_tasks > 0`, `increase(webhook_delivery_attempts_total{outcome="dead_letter"}[5m]) > 0`,
`webhook_circuit_state == 0` for > cooldown, `webhook_traced_spans_dropped` increasing,
and API `/ready` failing. Target services expose their metrics on their internal port 8000
(`/metrics`).

---

## Performance, load testing, and query plans

The design keeps PostgreSQL as the single arbiter of correctness and makes speed changes
that preserve leases/fences/constraints:

1. **Claim-shaped partial indexes** (`0002_queue_indexes.sql`) so each claim branch walks
   rows in `(time, id)` order without scanning terminal rows or sorting the queue.
2. **`LISTEN/NOTIFY` + fallback polling.** Ingest and replay publish `webhook_tasks` inside
   the relevant transaction; each worker holds a dedicated `LISTEN` connection and wakes
   immediately. The 500 ms poll remains the durable fallback if a notification is missed or
   the listener reconnects. Idle delivery latency is therefore bounded by worker/target RTT
   rather than the poll interval.
3. **No per-task polling loop when busy:** a full batch loops immediately; workers claim and
   deliver batches concurrently.
4. **Scrape-time queue gauges** expose depth, due count, and oldest-due age before tuning
   worker counts or batch sizes.

### Load probe

`scripts/loadtest.py` is Python-stdlib only. It signs unique Paystack events, drives them
through nginx at a selected rate/concurrency, reports ingest latency percentiles and status
counts, then waits until both tasks per event are terminal and reports delivery latency from
server timestamps (`received_at` → latest task `updated_at`), avoiding client-side polling
overhead in the number.

```bash
make loadtest
python3 scripts/loadtest.py --requests 200 --rate 15 --concurrency 8
python3 scripts/loadtest.py --requests 100 --rate 0 --concurrency 20   # burst: observe 429s
python3 scripts/loadtest.py --requests 20 --rate 5 --no-verify          # ingest only
```

Representative local run on this machine (clean Compose stack, Traced running, 40 signed
Paystack webhooks at 10/s, concurrency 4):

```text
ingest wall time: 3.91s (10.2 req/s attempted)
ingest statuses: 202=40
ingest latency ms: p50=15.9 p95=43.1 p99=89.0 max=89.0
accepted (202): 40/40
delivery settled: 40/40 within 60s; dead_letter_tasks=0
delivery latency (server timestamps) ms: p50=42 p95=82 p99=105 max=105
```

The sub-50 ms median delivery latency shows `LISTEN/NOTIFY` wakeups working: server-side
ordering is `received_at` → NOTIFY wakeup → claim → target call with cached Redis reply path
warm. Rates above nginx's 20 r/s + burst 40 return JSON `429` with `Retry-After: 1`; the
script reports status counts and fails on 5xx/network errors, dead-letter tasks, or unsettled
events.

### Query plan inspection

```bash
make explain   # runs scripts/explain.sql in webhook-db inside BEGIN … ROLLBACK
```

It runs `EXPLAIN (ANALYZE, BUFFERS)` for the two-branch claim, every queue stats query, and
lists all `delivery_tasks` indexes. Use `EXPLAIN` on production-sized data to confirm the
planner chooses `idx_delivery_tasks_claim_due` and `idx_delivery_tasks_claim_expired_lease`.

### Connection budget

Each API/worker/migrate process opens up to `DB_MAX_CONNS` (10) connections; each target
opens up to `TARGET_DB_POOL_MAX` (10). With 2 workers + API + 2 targets that is ~50 to
PostgreSQL's default `max_connections=100`. Raise `max_connections` or lower pools before
adding replicas, or place PgBouncer in transaction mode in front. Set per-role budgets
deliberately in production.

---

## Configuration

Copy `.env.example` to `.env` (`make up` does it if missing). Compose builds `DATABASE_URL`
from `POSTGRES_*`; the target services receive the same database plus `REDIS_URL`.

| Variable | Default | Used by | Notes |
|---|---|---|---|
| `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB` | `webhook` | db, engine, targets | Compose interpolation |
| `WEBHOOK_SECRET` | dev placeholder | api, drills, loadtest | required; fail-fast if empty |
| `TRACED_URL` | `http://api:8080` | api, worker, targets | absolute http(s) URL, required |
| `TRACED_API_KEY` | empty | api, worker, targets | `X-API-Key` omitted when empty |
| `TRACED_PUBLIC_URL` / `WEBHOOK_URL` | `http://localhost:8080` / `http://localhost:8090` | drills/loadtest | host-side URLs |
| `HTTP_ADDR` | `:8080` | api | internal only |
| `METRICS_ADDR` | `:9091` | api, worker | internal-only metrics listener; each container has its own |
| `DB_MAX_CONNS` | `10` | api, worker, migrate | pgx pool size |
| `ORDERS_TARGET_URL` / `LEDGER_TARGET_URL` | Compose service URLs | api | written onto new task rows |
| `TARGET_HTTP_TIMEOUT` | `5s` | worker | must be `< WORKER_TASK_TIMEOUT` |
| `MAX_ATTEMPTS` | `5` | api | copied onto new tasks |
| `SHUTDOWN_TIMEOUT` | `10s` | api | HTTP drain timeout |
| `WORKER_ID` | hostname | worker | recorded in `delivery_attempts.worker_id` |
| `WORKER_BATCH_SIZE` | `10` | worker | 1..10, also concurrency |
| `WORKER_POLL_INTERVAL` | `500ms` | worker | idle fallback poll; wakeups use NOTIFY |
| `WORKER_LEASE` | `30s` | worker | must be `> WORKER_TASK_TIMEOUT` |
| `WORKER_TASK_TIMEOUT` | `20s` | worker | detached per-task context |
| `CIRCUIT_FAILURE_THRESHOLD` | `5` | worker | consecutive transient failures to open |
| `CIRCUIT_COOLDOWN` | `10s` | worker | open duration before one half-open probe |
| `REDIS_URL` | `redis://webhook-redis:6379/0` | targets | shared Redis; empty/outage → Postgres fallback |
| `TARGET_DB_POOL_MAX` | `10` | targets | per-target Postgres pool |
| `IDEMPOTENCY_TTL_SECONDS` | `86400` | targets | Redis cache lifetime for completed keys |
| `IDEMPOTENCY_LOCK_TTL_MS` | `30000` | targets | in-progress reservation TTL |
| `IMAGE_VERSION` / `VCS_REF` | `dev` / `unknown` | compose builds | OCI image labels/build args |
| `LOG_LEVEL` | `info` | all | `debug`/`info`/`warn`/`error` |

Invalid engine configuration fails at startup with every problem listed (e.g.
`engine worker: invalid worker configuration: TARGET_HTTP_TIMEOUT must be shorter than WORKER_TASK_TIMEOUT; …`).
Check `docker compose config` after changing Compose interpolation.

---

## Security posture

- **Webhook authenticity:** raw-body HMAC with constant-time verification; signature checked
  before parsing/storage. Stripe optionally accepts `sha256=` prefix.
- **Edge:** nginx rate limit zone `20 r/s`, `burst=40 nodelay`, `/health` exempt; 2 MiB body
  cap at nginx + 1 MiB at API; JSON 429/413/502 bodies; `Retry-After: 1` on 429; server
  tokens off; security headers (`nosniff`, `DENY`, `no-referrer`, `no-store`); no redirects
  followed by the delivery client (prevents payload/trace header leakage); bounded response
  snippets; logs avoid payloads.
- **Network:** only nginx publishes `:8090`; DB/Redis/API/workers/targets/metrics are
  internal. Redis has no password by default for local Compose; production should add
  `requirepass`/ACLs, TLS, and network policy.
- **Containers:** official pinned base images (`golang:1.26-alpine`, `alpine:3.21`,
  `python:3.12-slim-bookworm`, `postgres:16-alpine`, `redis:7-alpine`,
  `nginx:1.30.0-alpine3.23`), multi-stage static Go binary, non-root users
  (`engine`, `appuser` uid 10001), healthchecks, OCI labels, `.dockerignore` files.
- **Supply chain:** CI runs `govulncheck`, `pip-audit`, Trivy filesystem scan, and pinned
  GitHub Actions; Dependabot watches Go, pip, Docker, and Actions. Pin base images by digest
  for bit-for-bit reproducible production builds.
- **Known gaps (intentional for this brief):** no authn/authz or audit actor on `/api/*`
  (inspection/replay), one shared `WEBHOOK_SECRET` for both providers (no separate secrets
  or Stripe timestamp tolerance), no TLS termination in Compose, no retention/partitioning,
  chaos controls are unauthenticated internal test surfaces, and Redis/Targets are single
  instances locally (targets can be scaled horizontally with shared Redis + Postgres; worker
  replicas already compete via SKIP LOCKED). See `TRADEOFFS.md`.

---

## CI/CD and images

### GitHub Actions (`.github/workflows/ci.yml`)

| Job | What it does |
|---|---|
| `engine` | Latest Go 1.26.x patch (`check-latest`), format check, `go vet`, `go test -race` against a PostgreSQL 16 service container (full integration suite), uploads coverage artifact. |
| `targets` | Python 3.12 + ruff, then pytest for `orders-service` and `ledger-service` against PostgreSQL 16 + Redis 7 service containers (replay across restart, Redis flush fallback, conflict, chaos rollback, concurrent same-key, Redis outage fallback, metrics). |
| `images` | Buildx builds all three app images (engine, orders, ledger) from official bases; smoke-checks the engine binary; uses GitHub Actions cache. |
| `security` | Latest Go 1.26.x patch, `govulncheck` (clean: no stdlib/module vulnerabilities), `pip-audit` on both target requirements files, Trivy filesystem scan (report mode, HIGH/CRITICAL, ignore unfixed). |
| `publish` | On pushes to `main` or tags `v*` only, after all checks pass: logs in to GHCR and pushes `webhook-engine-engine`, `webhook-engine-orders-service`, `webhook-engine-ledger-service` with tags `sha-<12>`, `<branch-or-tag>`, and `latest`. |

The publish job uses `GITHUB_TOKEN` and needs no extra repository secret; package write is
scoped to the job. Images are published under
`ghcr.io/<lowercase-owner>/<image-name>`. There is no deployment target in this repository, so
CD stops at publishing immutable images; wire your Kubernetes/Compose host to pull those tags
to complete deployment. `.github/dependabot.yml` opens weekly update PRs for Go, pip, Docker,
and Actions.

Images use official upstream bases; local Compose tags the built app images as
`webhook-engine-engine:local`, `webhook-engine-orders-service:local`,
`webhook-engine-ledger-service:local`. For production pin the base images by digest and
cosign-sign/publish SBOMs on top of the existing Trivy scan.

### Local CI

```bash
go install golang.org/x/vuln/cmd/govulncheck@latest  # optional, same tool as CI
python3 -m pip install -r services/orders-service/requirements.txt \
                      -r services/ledger-service/requirements.txt \
                      -r services/requirements-dev.txt
make ci            # gofmt check + vet + Go integration (-race, throwaway Postgres) + ruff + Python pytest
make test-race     # host Go unit/race tests only (Postgres tests skip)
make test-integration
make test-python
make lint-python
```

`make test-python` starts throwaway `webhook-engine-py-test-db` and
`webhook-engine-py-test-redis` containers on `127.0.0.1:55433` / `56379`, runs both suites,
and removes them via a trap. Tests drop/recreate only the `orders`/`ledger` schemas and flush
throwaway Redis DB 0.

---

## Sabotage drills (`make simulate-*`)

All drills use only Python stdlib, assert through the public API / service state, and exit
non-zero on the first mismatch. They are the executable proof of the guarantees above.

| Target | What it proves |
|---|---|
| `make simulate-payment` | Signed webhook → `202`; both targets succeed on attempt 1; full 5-span trace tree is verified in Traced (root → two worker spans → two target spans, correct parents). |
| `make simulate-duplicate` | Exact retry → `200 duplicate_ignored` with original IDs; same event ID + changed payload → `422` with the brief's exact message; still exactly two tasks. |
| `make simulate-chaos` | `orders-service fail_next_n=2`: attempts 1–2 return 503, attempt 3 succeeds; recorded gaps are ≥ ~2 s then ≥ ~4 s (backoff increases); `ledger-service` has exactly 1 attempt and 1 credit; failed attempts did not apply the order effect. |
| `make simulate-deadletter` | `orders-service fail_next_n=5` → 5 attempts with 503 → `dead_letter`; stale-version replay → `409`; current-version replay → `200` (`pending`, `attempt_count=0`, `version+1`) → succeeds; ledger not re-run; total orders attempts = 6. |
| `make simulate-lease` | Task forced to `processing` with expired lease; worker reclaims (`attempt_count` 1 → 2, version unchanged); target returns cached idempotent response; business effect delta remains exactly 1. |

Drills use a clean Compose stack with Traced reachable. Each drill prints every asserted
status, count, backoff gap, effect delta, and trace parent; it exits non-zero on the first
mismatch, so the run itself is the evidence.

---

## Tests

```bash
make test                # go test ./...            (unit tests; Postgres tests skip)
make test-race           # go test -race ./...      (required race tests)
make test-integration    # throwaway postgres:16-alpine + go test -race -count=1 -v ./...
make test-python         # target pytest suites against throwaway Postgres 16 + Redis 7
make lint-python         # ruff check services
make vet                 # go vet ./...
make fmt-check           # gofmt -l gate
```

What is covered:

- **Go domain (pure):** Paystack SHA-512 / Stripe SHA-256 verification, `sha256=` prefix,
  tampered/wrong secret/malformed hex, raw-body SHA-256, provider payload extraction
  (raw-number ID preservation, fallbacks, invalid shapes), backoff math and caps,
  `NextDelay` (Retry-After precedence/cap/negative), HTTP failure classification,
  `FailureStatusFor` permanent vs transient, task defaults/status helpers, UUID/trace/span
  validators, W3C `FormatTraceparent`.
- **Go application (fakes, `-race`):** ingest decision table (created/duplicate/conflict, no
  span for duplicate/conflict, signature checked before parsing), ingest metrics per outcome,
  worker success/transient/permanent retry/dead-letter, exact `next_attempt_at`, Retry-After
  cap, circuit breaker state machine (open → half-open single probe → close/reopen), deferral
  without HTTP/span and with skipped metric, concurrent batch delivery, panic isolation,
  immediate full-batch drain, signal wakeup with hour-long poll fallback, graceful cancel,
  stale-fence audit, replay validation, list limit clamping.
- **Go adapters:** HTTP contract (every status/body, 404/405 JSON, 413, strict replay JSON,
  security headers, panic → 500, request logging, OpenAPI endpoint, bounded route-pattern
  metrics labels); Traced wire format/batching/API key optional/overflow drops/flush; delivery
  client headers incl. Traceparent, `Retry-After` seconds/date parsing, timeout, no redirects,
  body cap; Prometheus text adapter (all engine metrics, queue gauges, failure omission);
  config loaders/invariants incl. circuit breaker; system IDs/jitter/clock.
- **Go PostgreSQL integration (real Postgres 16, `-race`):** migrations idempotent,
  concurrent-safe, checksum drift, partial indexes; ingest created/duplicate/conflict/cross-
  provider, atomic rollback, 8 concurrent identical ingests → one winner; claim ordering/
  limit/leases/stale expiry; 4 concurrent claimers over 40 tasks → each claimed once;
  record success/retry/dead-letter; skipped circuit deferral decrements attempt without audit
  row; fencing after replay and lease reclaim; optimistic replay (wrong version, missing task,
  8 concurrent → one winner); queue stats due/oldest age; LISTEN/NOTIFY wakeup and cancellation;
  list/detail reads, CHECK constraints, cascade deletes.
- **Python targets (real Redis + Postgres):** required key/invalid JSON, Redis-cached replay
  across simulated process restart (preserved effect totals), key/hash conflict 422, Redis
  flush → Postgres replay + cache repopulation, Redis outage → Postgres fallback, chaos
  rollback + reservation release, replay does not consume chaos, 8 concurrent same-key
  requests apply exactly one effect, health/metrics, W3C traceparent parser.

---

## Project structure

```
.
├── .github/
│   ├── workflows/ci.yml        # engine + targets + images + security + GHCR publish
│   └── dependabot.yml          # weekly Go/pip/Docker/Actions updates
├── docker-compose.yml          # project webhook-engine; 7 services; internal + traced_traced
├── Makefile                    # up/down/logs, tests, lint, ci, drills, loadtest, explain, metrics
├── .env.example                # all tunables and defaults
├── nginx/nginx.conf            # rate limit, proxy headers, JSON errors/access log
├── scripts/
│   ├── simulate.py             # stdlib sabotage drills (5 scenarios)
│   ├── loadtest.py             # stdlib signed-webhook load/latency probe
│   └── explain.sql             # EXPLAIN ANALYZE queue claim/stats + index inventory
├── engine/
│   ├── Dockerfile              # multi-stage Go build, Alpine runtime, non-root, labels
│   ├── cmd/engine/main.go      # composition root: config, adapters, servers, shutdown
│   └── internal/
│       ├── domain/             # pure types/rules: HMAC, extraction, backoff/classification, IDs
│       ├── ports/              # interfaces owned by core (+ Tracer, Metrics, TaskSignal, QueueStats)
│       ├── app/                # ReceiverService, DispatcherWorker, circuit breaker, Replay, Inspection
│       ├── config/             # env parsing + invariants
│       └── adapters/
│           ├── postgres/       # migrations 0001/0002, claim SQL, fencing, notify/listen, stats
│           ├── httpapi/        # routes, middleware, DTOs, embedded openapi.yaml
│           ├── metrics/        # stdlib Prometheus text exposition + internal server
│           ├── traced/         # async buffered native Traced exporter
│           ├── httpdelivery/   # downstream client, Traceparent, Retry-After
│           └── system/         # clock, crypto IDs, jitter
└── services/
    ├── pyproject.toml          # ruff + pytest config for target services
    ├── requirements-dev.txt    # pytest, httpx, ruff (CI/local tests, not runtime images)
    ├── orders-service/         # POST /fulfill-order, Redis+PG idempotency, chaos, metrics, tests
    └── ledger-service/         # POST /credit-wallet, Redis+PG idempotency, chaos, metrics, tests
```

---

## Operations runbook

**Health and status**

```bash
make ps
curl -s http://localhost:8090/health
curl -s http://localhost:8090/ready
docker compose logs --tail=100 webhook-api webhook-worker orders-service ledger-service webhook-redis
docker compose exec -T webhook-db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "
  SELECT status, count(*) FROM delivery_tasks GROUP BY status ORDER BY status;"'
```

**Inspect a stuck/dead-lettered task and replay it**

```bash
curl -s 'http://localhost:8090/api/events?limit=10'
curl -s 'http://localhost:8090/api/events/<event_id>'
# copy the task id + current version from the response
curl -s -X POST 'http://localhost:8090/api/tasks/<task_id>/replay' \
  -H 'Content-Type: application/json' -d '{"version":<current_version>}'
```

`409 version conflict` means the task moved since you read it — re-read and retry. A replay
resets only that task and publishes a worker wakeup. Dead-lettered tasks keep their audit
attempts; replays append new attempt rows starting at attempt 1 with the new version.

**Circuit breaker tripped?**

`webhook_circuit_state{target} == 0`, `webhook_delivery_deferred_total` rising, and logs
`delivery deferred by circuit breaker`. Fix the target, wait `CIRCUIT_COOLDOWN` for a probe,
or restart workers. Deferred tasks keep `attempt_count` unchanged and are already scheduled
at `openUntil`.

**Redis degraded?**

Target `/health` shows `redis: degraded`, `/state` shows `idempotency_store: redis+postgres`,
and logs show fallback warnings. Requests continue through the Postgres ledger; restore
Redis and the cache repopulates on replay/new writes. Do not delete the Postgres effect
tables to "reset" idempotency.

**Queue is slow / backing up**

Run `make explain`, `make metrics`, and `make loadtest`; check `webhook_queue_oldest_due_seconds`
and `webhook_queue_due_tasks`. Confirm workers are healthy and `LISTEN` connections are not
failing (poll fallback still works at 500 ms). Scale `webhook-worker` replicas and adjust the
Postgres connection budget; keep batch/concurrency/timeout invariants intact.

**Migrations**

Running `webhook-api` executes `/app/engine migrate && exec /app/engine api`. Embedded
migrations are forward-only and checksummed; never edit an applied file — add
`NNNN_name.sql`. In Kubernetes/production run `engine migrate` as a separate Job with
expand/contract discipline before rolling API/workers.

---

## Tradeoffs and limitations

`TRADEOFFS.md` (≤ 800 words) explains the key choices: Postgres queue vs broker, Redis cache
plus Postgres effect ledger, at-least-once delivery with idempotent effects, leases/fencing,
optimistic replay, circuit breaker semantics, stdlib telemetry/OpenAPI, migrations, and what
is intentionally missing (auth on admin API, per-provider secrets/timestamp tolerance,
TLS/password-protected Redis, retention/partitioning, target horizontal scaling defaults).
