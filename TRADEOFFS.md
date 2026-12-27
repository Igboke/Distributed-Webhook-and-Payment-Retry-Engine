# Engineering tradeoffs

This system favours **durable correctness over feature breadth**, optimising for duplicate
delivery, crash recovery, and concurrent workers.

## PostgreSQL as store, queue, and effect ledger

`delivery_tasks` is the queue using `FOR UPDATE SKIP LOCKED`; ingest commits the event and
both tasks in **one transaction**. Two partial indexes match the claim's pending/retrying and
expired-lease branches so selection stays order-preserving without scanning terminal rows.
`LISTEN/NOTIFY` wakes idle workers; the 500 ms poll is the durable fallback. Queue load
shares PostgreSQL's CPU/I/O and the SQL is hand-written; move to an outbox + broker only at
measured scale while keeping database-side idempotency and fencing.

Each target also owns a PostgreSQL effect table (primary key `idempotency_key`, response
JSONB) because a cache cannot commit a business effect and its stored response atomically.

## Redis for target idempotency — with a database backstop

Redis is the shared reservation and response cache across replicas and restarts:
`in_progress` reservation with TTL and owner token, `done` response cache, conflict detection,
and Lua compare-and-complete/release. PostgreSQL stays the durable ledger and fallback when
Redis is flushed or down. Two stores add explicit failure modes; an in-memory cache breaks on
restart/replicas. A cache miss falls back to the ledger and repopulates Redis; effects cannot
double-apply. Redis uses AOF with `noeviction`, since evicting keys weakens the guarantee.

## At-least-once delivery, at-most-once effects

A worker can crash after a target commits but before Go records the outcome; the lease
expires and the task retries. At-least-once delivery is harmless via the stable
`X-Idempotency-Key` and Redis/Postgres target idempotency. Failures are never cached: chaos
rolls back and releases the reservation, so retries do real work and replays do not consume
`fail_next_n`.

## Leases, fencing, and retry classification

Workers claim up to 10 tasks and deliver **concurrently**; sequentially, ten 5 s timeouts
could outlive a 30 s lease. Config enforces `TARGET_HTTP_TIMEOUT (5s) <
WORKER_TASK_TIMEOUT (20s) < WORKER_LEASE (30s)`. Fencing closes the remaining window:
completion updates only when `(status='processing', version, attempt_count)` still match.
Replay bumps `version`; reclaim bumps `attempt_count`; stale workers are fenced, but their
audit row remains because the HTTP call happened.

Only transient failures retry (408, 429, 5xx, transport/timeouts). Other 3xx/4xx responses
dead-letter immediately instead of burning budget. `Retry-After` (seconds or HTTP-date) wins
over backoff, capped at 5 minutes; otherwise delay is `2^attempt` seconds + 0–500 ms jitter.

## Circuit breaker: per-worker, budget-preserving

A per-target breaker in each worker opens after consecutive transient failures and allows
one half-open probe after cooldown. An open breaker **defers** tasks: no HTTP call, audit row,
or span, and the store decrements the claim's `attempt_count` so budget is not consumed.
Correctness never depends on breaker state; the tradeoff is per-replica state.

## Replay: optimistic version, 404 vs 409

Replay updates only `WHERE id=$1 AND version=$2`, increments `version`, resets
`attempt_count`, and publishes `pg_notify`. Concurrent replays yield one 200 and one 409. The
brief says "0 rows → 409"; an existence check makes missing tasks 404 and stale versions 409.
Workers never touch `version`, so delivery does not contend with operators.

## Stdlib telemetry, Prometheus text, and OpenAPI

The core uses `net/http`, hand-written SQL, a small async Traced exporter, a stdlib
Prometheus-text adapter, and embedded OpenAPI YAML; the only third-party Go module is
`pgx/v5`. Traced stays the trace backend: we added W3C `traceparent`, outcome tags
(`task.outcome`, `failure.class`, `retry.after_ms`), and Prometheus metrics. A trace is
`error` when any span errored (including recovered attempts) while the root span stays `ok`;
business outcome comes from `delivery_tasks.status`, metrics, or outcome tags. The cost is
features an OTel/Prom SDK gives free; telemetry stays best-effort.

## Migrations and delivery pipeline

Migrations are embedded, forward-only, advisory-locked, and checksummed. No down migrations
or ORM: rollback plans are manual and mistakes fixed forward. CI runs Go race + PostgreSQL
integration, target pytest with Redis/Postgres, image builds, govulncheck, pip-audit, and
Trivy, then publishes GHCR images on `main`/tags. No deployment target exists, so CD ends at
images. Base images are official and tag-pinned; production should pin digests and sign.

## What is deliberately missing

- **No auth on `/api/*`** (inspection/replay); production needs OIDC/mTLS, roles, and an audit actor.
- **One shared `WEBHOOK_SECRET`**, no separate provider secrets or Stripe timestamp tolerance.
- **Redis is unauthenticated internally** and single-instance; production needs auth/TLS and HA.
- **Rate limiting is nginx per-IP** (20 r/s, burst 40): coarse behind proxies.
- **No retention/archival/partitioning** of events, tasks, attempts, or effect tables.
- **Chaos controls are unauthenticated test surfaces**; idempotency is durable, chaos is not.
- **Postgres connections** grow with replicas; lower pools or add PgBouncer.

None of these gaps affects the core guarantees: no lost accepted webhooks, no duplicate
business effects in tested failures, and no two workers holding one live task.
