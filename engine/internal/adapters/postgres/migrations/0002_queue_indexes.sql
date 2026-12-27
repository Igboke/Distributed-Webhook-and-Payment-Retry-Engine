-- 0002_queue_indexes.sql — indexes shaped for the two-branch SKIP LOCKED claim query.
--
-- The original (status, next_attempt_at) index remains for compatibility and simple
-- status lookups. These partial indexes let each claim branch walk rows already in
-- (time, id) order without scanning terminal rows or sorting the whole queue.
CREATE INDEX idx_delivery_tasks_claim_due
    ON delivery_tasks (next_attempt_at, id)
    WHERE status IN ('pending', 'retrying');

CREATE INDEX idx_delivery_tasks_claim_expired_lease
    ON delivery_tasks (locked_until, id)
    WHERE status = 'processing';
