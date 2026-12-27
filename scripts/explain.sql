-- scripts/explain.sql — inspect the query plans behind the queue hot paths.
-- Run with: make explain (uses the running webhook-db container and env credentials).
--
-- EXPLAIN ANALYZE executes the SELECTs; the explicit transaction + ROLLBACK releases the
-- brief FOR UPDATE row locks and leaves the queue unchanged.
\timing on
BEGIN;

-- 1. Two-branch SKIP LOCKED claim: both branches should use the partial indexes
--    idx_delivery_tasks_claim_due / idx_delivery_tasks_claim_expired_lease as the queue
--    grows (small demo tables may legitimately choose a sequential scan until ANALYZE).
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
WITH due_pending AS (
    SELECT id, next_attempt_at
    FROM delivery_tasks
    WHERE status IN ('pending', 'retrying') AND next_attempt_at <= now()
    ORDER BY next_attempt_at ASC, id ASC
    LIMIT 10
    FOR UPDATE SKIP LOCKED
),
due_expired AS (
    SELECT id, next_attempt_at
    FROM delivery_tasks
    WHERE status = 'processing' AND locked_until IS NOT NULL AND locked_until < now()
    ORDER BY locked_until ASC, id ASC
    LIMIT 10
    FOR UPDATE SKIP LOCKED
),
candidates AS (
    SELECT id, next_attempt_at FROM due_pending
    UNION ALL
    SELECT id, next_attempt_at FROM due_expired
)
SELECT id, next_attempt_at
FROM candidates
ORDER BY next_attempt_at ASC, id ASC
LIMIT 10;

-- 2. Scrape-time queue health queries (used by /metrics).
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
SELECT status, count(*)::bigint
FROM delivery_tasks
GROUP BY status;

EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
SELECT count(*)::bigint,
       COALESCE(MAX(EXTRACT(EPOCH FROM (now() - next_attempt_at))), 0)::float8
FROM delivery_tasks
WHERE (status IN ('pending', 'retrying') AND next_attempt_at <= now())
   OR (status = 'processing' AND locked_until IS NOT NULL AND locked_until < now());

-- 3. Index inventory: partial claim indexes must exist alongside the brief's due index.
SELECT indexname, indexdef
FROM pg_indexes
WHERE schemaname = 'public' AND tablename = 'delivery_tasks'
ORDER BY indexname;

ROLLBACK;
