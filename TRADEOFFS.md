# Engineering tradeoffs

This system favours **durable correctness over feature breadth**. The brief's hard
problems are duplicate delivery, crash recovery, and concurrent workers; the choices below
optimise for those.

## PostgreSQL as both store and queue

One Postgres table (`delivery_tasks`) is the job queue, using `FOR UPDATE SKIP LOCKED`
instead of Kafka, RabbitMQ, or Redis. Ingest inserts the event and both fan-out tasks in
**one transaction**, so a webhook is never half-recorded. Competing workers claim disjoint
rows without blocking each other, and leases and versions live beside the data. The cost is
polling (every 500 ms) instead of push, and queue load shares the database's CPU and I/O.
At much higher throughput we would partition the table or move to a log-based broker with
an outbox — while keeping the database-side idempotency and fencing.

## Two idempotency heads: event ID + raw-body SHA-256

A unique `(provider, provider_event_id)` alone cannot separate a harmless provider retry
from an ID reused with different content. Storing the SHA-256 of the raw body adds that
distinction: same hash → `200 duplicate_ignored` with the original `event_id` and
`trace_id`; different hash → `422`. Hashing raw bytes rather than re-serialised JSON is
deliberate: providers retry identical bytes, and normalising JSON would hide real
conflicts. The cost: the same semantic JSON with different whitespace is a conflict.

## Delivery is at-least-once; effects are at-most-once

A worker can crash after a target commits but before the outcome is written, so the task
runs again once the 30 s lease expires. We accept at-least-once delivery and make it
harmless: every attempt sends the same `X-Idempotency-Key` (the task UUID), and targets
replay the cached response for repeats. The demo target cache is **in-memory per
process** — lost on restart and not shared across replicas. The `simulate-lease` drill
proves the protocol; production would use a shared store with a TTL.

## Leases, concurrent batches, and fencing

A worker claims up to 10 tasks and delivers them **concurrently**. Sequentially, ten 5 s
timeouts could hold a 30 s lease for 50 s and invite duplicate claims. Config enforces
`TARGET_HTTP_TIMEOUT (5s) < WORKER_TASK_TIMEOUT (20s) < WORKER_LEASE (30s)`. A lease always
leaves a window where a slow worker and a reclaimer both act; **fencing** closes it.
Completion updates the task only when `(status='processing', version, attempt_count)` still
match the claim. Replay bumps `version`; reclaim bumps `attempt_count`; either fences out
the stale worker. The fenced attempt's audit row is still written, because the HTTP call
really happened. That adds two predicate columns and one concept to explain — worth it to
stop a slow worker overwriting newer state.

## Admin replay: optimistic version, 404 vs 409

Replay takes the `version` the operator saw and updates only `WHERE id=$1 AND version=$2`,
incrementing `version` and resetting `attempt_count`. Two simultaneous replays yield one
200 and one 409, with no lost update. Workers never touch `version`, so delivery does not
contend with operators. The brief says "0 rows → 409"; we added an existence check on the
zero-row path so a missing task returns 404 and a real stale version returns 409. That is
more truthful and costs one query only on the failure path.

## Rolled-our-own HTTP edge and tracer

The core uses stdlib `net/http`, hand-written SQL, and a small async Traced exporter; the
only third-party Go module is `pgx/v5`. The supply chain stays small and the claim SQL,
DTO contract, and telemetry wire format are directly auditable. The cost is features a
framework or OpenTelemetry SDK gives for free. Spans are best-effort: a bounded buffer
drops under a Traced outage so telemetry never delays a payment. Locally Traced runs in
compatibility mode, so `TRACED_API_KEY` is empty and the header is omitted; setting the
key is the only change needed for auth mode.

## Migrations

Embedded, forward-only SQL applied by the binary under a Postgres advisory lock, with
SHA-256 checksums to detect edited files. No down migrations and no ORM. Reproducible and
concurrency-safe, at the cost of writing rollback plans by hand and fixing mistakes
forward with a new numbered file.

## What is deliberately missing

- **No authentication on `/api/*`** (inspection and replay). The API is reachable only
  through nginx on localhost; production needs authn/authz and an audit actor.
- **One shared `WEBHOOK_SECRET`** for both providers, and no timestamp/replay window
  beyond event-ID dedupe. Per-provider secrets and signed timestamps are additive changes.
- **Rate limiting is nginx's per-IP `limit_req`** (20 r/s, burst 40): coarse behind
  proxies, and no defence against sustained distributed traffic.
- **No retention or archival** of events, tasks, and attempts.
- **In-memory chaos and idempotency state** in the targets: deterministic for drills, not
  suitable for multi-replica production targets.

None of these gaps affects the core guarantees: no lost accepted webhooks, no duplicate
business effects in the demonstrated failure modes, and no two workers taking the same task.
