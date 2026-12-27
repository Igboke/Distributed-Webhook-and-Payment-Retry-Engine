-- 0001_init.sql — initial schema for the Distributed Webhook & Payment Retry Engine.
--
-- Forward-only: never edit a migration that has been applied anywhere. Add a new
-- numbered file (0002_*.sql, ...) instead. The migrator stores a SHA-256 checksum of each
-- applied file and refuses to run if an old file changes.

-- One row per unique provider webhook event.
CREATE TABLE webhook_events (
    id                UUID PRIMARY KEY,
    provider          TEXT NOT NULL CHECK (provider IN ('paystack', 'stripe')),
    provider_event_id TEXT NOT NULL,
    event_type        TEXT NOT NULL,
    payload           JSONB NOT NULL,
    payload_hash      TEXT NOT NULL,
    trace_id          TEXT NOT NULL,
    root_span_id      TEXT NOT NULL,
    received_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT webhook_events_provider_event_unique UNIQUE (provider, provider_event_id),
    CONSTRAINT webhook_events_trace_id_format CHECK (trace_id ~ '^[0-9a-f]{32}$'),
    CONSTRAINT webhook_events_root_span_id_format CHECK (root_span_id ~ '^[0-9a-f]{16}$'),
    CONSTRAINT webhook_events_payload_hash_format CHECK (payload_hash ~ '^[0-9a-f]{64}$')
);

CREATE INDEX idx_webhook_events_received_at ON webhook_events (received_at DESC, id DESC);

-- One row per (event, downstream target): the unit of delivery, retry, and idempotency.
CREATE TABLE delivery_tasks (
    id              UUID PRIMARY KEY,
    event_id        UUID NOT NULL REFERENCES webhook_events(id) ON DELETE CASCADE,
    target_name     TEXT NOT NULL,
    target_url      TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'processing', 'succeeded', 'retrying', 'dead_letter')),
    attempt_count   INT NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    max_attempts    INT NOT NULL DEFAULT 5 CHECK (max_attempts >= 1),
    version         INT NOT NULL DEFAULT 1 CHECK (version >= 1),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_until    TIMESTAMPTZ NULL,
    last_error      TEXT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT delivery_tasks_event_target_unique UNIQUE (event_id, target_name)
);

-- Fast worker polling of due tasks: (status, next_attempt_at) as required by the brief.
CREATE INDEX idx_delivery_tasks_due ON delivery_tasks (status, next_attempt_at);
CREATE INDEX idx_delivery_tasks_event_id ON delivery_tasks (event_id);

-- Immutable audit log: one row per HTTP delivery call actually made.
CREATE TABLE delivery_attempts (
    id             UUID PRIMARY KEY,
    task_id        UUID NOT NULL REFERENCES delivery_tasks(id) ON DELETE CASCADE,
    attempt_number INT NOT NULL CHECK (attempt_number >= 1),
    worker_id      TEXT NOT NULL,
    span_id        TEXT NOT NULL,
    http_status    INT NULL,
    duration_ms    BIGINT NOT NULL CHECK (duration_ms >= 0),
    error_message  TEXT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_delivery_attempts_task_id ON delivery_attempts (task_id, created_at);
