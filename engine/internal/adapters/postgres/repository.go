package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"webhook-engine/internal/domain"
	"webhook-engine/internal/ports"
)

const (
	eventColumns = `id, provider, provider_event_id, event_type, payload, payload_hash, trace_id, root_span_id, received_at`
	taskColumns  = `id, event_id, target_name, target_url, status, attempt_count, max_attempts, version, next_attempt_at, locked_until, last_error, updated_at`
	// taskAvailableChannel is the PostgreSQL NOTIFY channel for best-effort worker wakeups.
	taskAvailableChannel = "webhook_tasks"
)

// Repository implements ports.EventRepository on top of a pgx pool.
type Repository struct {
	pool *pgxpool.Pool
}

// NewRepository wraps pool. The pool must be non-nil.
func NewRepository(pool *pgxpool.Pool) (*Repository, error) {
	if pool == nil {
		return nil, errors.New("postgres: pool is required")
	}
	return &Repository{pool: pool}, nil
}

// rowScanner is satisfied by pgx.Row and pgx.Rows.
type rowScanner interface {
	Scan(dest ...any) error
}

// ---- ingest -----------------------------------------------------------------------

// Ingest is the transactional heart of ingestion:
//
//  1. INSERT the event with ON CONFLICT (provider, provider_event_id) DO NOTHING.
//  2. If no row was inserted (the provider event ID already exists), SELECT the existing
//     row in the same transaction and compare payload_hash:
//     equal → duplicate, different → hash conflict.
//  3. If the event was inserted, INSERT one delivery task per target in the same
//     transaction, then COMMIT. Any failure rolls everything back.
func (r *Repository) Ingest(ctx context.Context, event domain.WebhookEvent, tasks []domain.DeliveryTask) (domain.IngestOutcome, error) {
	eventUUID, err := uuidParam(event.ID)
	if err != nil {
		return domain.IngestOutcome{}, fmt.Errorf("ingest webhook event: %w", err)
	}
	taskUUIDs := make([]pgtype.UUID, len(tasks))
	taskEventUUIDs := make([]pgtype.UUID, len(tasks))
	for i, task := range tasks {
		if taskUUIDs[i], err = uuidParam(task.ID); err != nil {
			return domain.IngestOutcome{}, fmt.Errorf("ingest webhook event: task %d: %w", i, err)
		}
		if taskEventUUIDs[i], err = uuidParam(task.EventID); err != nil {
			return domain.IngestOutcome{}, fmt.Errorf("ingest webhook event: task %d: %w", i, err)
		}
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return domain.IngestOutcome{}, fmt.Errorf("begin ingest transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after a successful Commit

	tag, err := tx.Exec(ctx, `
		INSERT INTO webhook_events (`+eventColumns+`)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (provider, provider_event_id) DO NOTHING`,
		eventUUID,
		string(event.Provider),
		event.ProviderEventID,
		event.EventType,
		[]byte(event.Payload),
		event.PayloadHash,
		event.TraceID,
		event.RootSpanID,
		event.ReceivedAt,
	)
	if err != nil {
		return domain.IngestOutcome{}, fmt.Errorf("insert webhook event: %w", err)
	}

	if tag.RowsAffected() == 0 {
		// The conflicting row is visible to this transaction now: either it was already
		// committed, or the concurrent inserter committed while our INSERT waited.
		existing, err := scanEvent(tx.QueryRow(ctx, `
			SELECT `+eventColumns+`
			FROM webhook_events
			WHERE provider = $1 AND provider_event_id = $2`,
			string(event.Provider), event.ProviderEventID,
		))
		if err != nil {
			return domain.IngestOutcome{}, fmt.Errorf("load existing event after conflict: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return domain.IngestOutcome{}, fmt.Errorf("commit duplicate lookup: %w", err)
		}
		if existing.PayloadHash == event.PayloadHash {
			return domain.IngestOutcome{Result: domain.IngestDuplicate, Event: existing}, nil
		}
		return domain.IngestOutcome{Result: domain.IngestHashConflict, Event: existing}, nil
	}

	for i, task := range tasks {
		if _, err := tx.Exec(ctx, `
			INSERT INTO delivery_tasks (`+taskColumns+`)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`,
			taskUUIDs[i],
			taskEventUUIDs[i],
			task.TargetName,
			task.TargetURL,
			string(task.Status),
			task.AttemptCount,
			task.MaxAttempts,
			task.Version,
			task.NextAttemptAt,
			task.LockedUntil,
			task.LastError,
			task.UpdatedAt,
		); err != nil {
			return domain.IngestOutcome{}, fmt.Errorf("insert delivery task for target %q: %w", task.TargetName, err)
		}
	}

	// Wake idle workers at commit time. NOTIFY is transactional (delivered only if this
	// transaction commits) and best-effort: the 500 ms poll remains the durable fallback.
	if _, err := tx.Exec(ctx, `SELECT pg_notify($1, '')`, taskAvailableChannel); err != nil {
		return domain.IngestOutcome{}, fmt.Errorf("notify task availability: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.IngestOutcome{}, fmt.Errorf("commit ingest transaction: %w", err)
	}
	return domain.IngestOutcome{Result: domain.IngestCreated, Event: event}, nil
}

// ---- worker queue -----------------------------------------------------------------

// claimDueSQL atomically claims up to $1 due tasks and leases them for $2 seconds.
//
// The first CTE locks candidate rows with FOR UPDATE SKIP LOCKED, so concurrent workers
// never wait on each other and never receive the same row. The UPDATE increments
// attempt_count and sets locked_until in the same statement that flips the status to
// processing. The second CTE joins the event data the worker needs for delivery and
// spans. Note that version is intentionally NOT touched here: version is the admin
// optimistic-lock token, while the worker fence uses (version, attempt_count) as read
// at claim time (see RecordAttempt).
const claimDueSQL = `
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
    SELECT id, next_attempt_at
    FROM candidates
    ORDER BY next_attempt_at ASC, id ASC
    LIMIT $1
),
claimed AS (
    UPDATE delivery_tasks t
    SET status = 'processing',
        attempt_count = t.attempt_count + 1,
        locked_until = now() + make_interval(secs => $2),
        updated_at = now()
    FROM due
    WHERE t.id = due.id
    RETURNING t.*
)
SELECT c.id, c.event_id, c.target_name, c.target_url, c.status, c.attempt_count,
       c.max_attempts, c.version, c.next_attempt_at, c.locked_until, c.last_error, c.updated_at,
       e.trace_id, e.root_span_id, e.event_type, e.provider, e.provider_event_id, e.payload
FROM claimed c
JOIN webhook_events e ON e.id = c.event_id
ORDER BY c.next_attempt_at ASC, c.id ASC`

// ClaimDueTasks implements ports.TaskQueue.
func (r *Repository) ClaimDueTasks(ctx context.Context, limit int, lease time.Duration) ([]domain.ClaimedTask, error) {
	if limit <= 0 {
		return nil, nil
	}
	if lease <= 0 {
		return nil, errors.New("postgres: claim lease must be positive")
	}
	rows, err := r.pool.Query(ctx, claimDueSQL, limit, lease.Seconds())
	if err != nil {
		return nil, fmt.Errorf("claim due tasks: %w", err)
	}
	defer rows.Close()

	claimed := make([]domain.ClaimedTask, 0, limit)
	for rows.Next() {
		var (
			c        domain.ClaimedTask
			status   string
			provider string
			payload  []byte
		)
		if err := rows.Scan(
			&c.Task.ID, &c.Task.EventID, &c.Task.TargetName, &c.Task.TargetURL, &status,
			&c.Task.AttemptCount, &c.Task.MaxAttempts, &c.Task.Version,
			&c.Task.NextAttemptAt, &c.Task.LockedUntil, &c.Task.LastError, &c.Task.UpdatedAt,
			&c.TraceID, &c.RootSpanID, &c.EventType, &provider, &c.ProviderEventID, &payload,
		); err != nil {
			return nil, fmt.Errorf("scan claimed task: %w", err)
		}
		c.Task.Status = domain.TaskStatus(status)
		c.Provider = domain.Provider(provider)
		c.Payload = append(json.RawMessage(nil), payload...)
		claimed = append(claimed, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate claimed tasks: %w", err)
	}
	return claimed, nil
}

// RecordAttempt writes the attempt audit row and applies the outcome to the task in one
// transaction. The task update is fenced:
//
//	WHERE id = $1 AND status = 'processing' AND version = $2 AND attempt_count = $3
//
// where ($2, $3) are the Version and AttemptNumber the worker received when it claimed
// the task. If an admin replay bumped version or an expired lease was reclaimed (which
// increments attempt_count), the update matches zero rows and applied is false — but the
// audit row is still inserted because the HTTP call really happened.
func (r *Repository) RecordAttempt(ctx context.Context, o domain.AttemptOutcome) (bool, error) {
	switch o.Status {
	case domain.StatusSucceeded, domain.StatusRetrying, domain.StatusDeadLetter:
	default:
		return false, fmt.Errorf("postgres: invalid attempt outcome status %q", o.Status)
	}
	taskUUID, err := uuidParam(o.TaskID)
	if err != nil {
		return false, fmt.Errorf("record attempt: %w", err)
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin attempt transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var errorMessage *string
	if o.ErrorMessage != "" {
		msg := o.ErrorMessage
		errorMessage = &msg
	}

	if o.Skipped {
		// Circuit-breaker deferral: no HTTP call happened, so no attempt audit row is
		// written and the claim's attempt_count increment is undone. The task remains
		// fenced by (version, attempt_count) like any other completion.
		if o.Status != domain.StatusRetrying {
			return false, fmt.Errorf("postgres: skipped outcome must be retrying, got %q", o.Status)
		}
		tag, err := tx.Exec(ctx, `
			UPDATE delivery_tasks
			SET status = 'retrying',
			    attempt_count = GREATEST(attempt_count - 1, 0),
			    locked_until = NULL,
			    last_error = $4,
			    next_attempt_at = $5,
			    updated_at = $6
			WHERE id = $1 AND status = 'processing' AND version = $2 AND attempt_count = $3`,
			taskUUID, o.Version, o.AttemptNumber, errorMessage, o.NextAttemptAt, o.CompletedAt)
		if err != nil {
			return false, fmt.Errorf("defer delivery task after circuit breaker: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("commit circuit-breaker deferral: %w", err)
		}
		return tag.RowsAffected() > 0, nil
	}

	attemptUUID, err := uuidParam(o.AttemptID)
	if err != nil {
		return false, fmt.Errorf("record attempt: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO delivery_attempts
			(id, task_id, attempt_number, worker_id, span_id, http_status, duration_ms, error_message, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		attemptUUID, taskUUID, o.AttemptNumber, o.WorkerID, o.SpanID,
		o.HTTPStatus, o.Duration.Milliseconds(), errorMessage, o.CompletedAt,
	); err != nil {
		return false, fmt.Errorf("insert delivery attempt: %w", err)
	}

	var tag interface{ RowsAffected() int64 }
	switch o.Status {
	case domain.StatusSucceeded:
		tag, err = tx.Exec(ctx, `
			UPDATE delivery_tasks
			SET status = 'succeeded',
			    locked_until = NULL,
			    last_error = NULL,
			    updated_at = $4
			WHERE id = $1 AND status = 'processing' AND version = $2 AND attempt_count = $3`,
			taskUUID, o.Version, o.AttemptNumber, o.CompletedAt)
	case domain.StatusRetrying:
		tag, err = tx.Exec(ctx, `
			UPDATE delivery_tasks
			SET status = 'retrying',
			    locked_until = NULL,
			    last_error = $4,
			    next_attempt_at = $5,
			    updated_at = $6
			WHERE id = $1 AND status = 'processing' AND version = $2 AND attempt_count = $3`,
			taskUUID, o.Version, o.AttemptNumber, errorMessage, o.NextAttemptAt, o.CompletedAt)
	case domain.StatusDeadLetter:
		tag, err = tx.Exec(ctx, `
			UPDATE delivery_tasks
			SET status = 'dead_letter',
			    locked_until = NULL,
			    last_error = $4,
			    updated_at = $5
			WHERE id = $1 AND status = 'processing' AND version = $2 AND attempt_count = $3`,
			taskUUID, o.Version, o.AttemptNumber, errorMessage, o.CompletedAt)
	}
	if err != nil {
		return false, fmt.Errorf("update delivery task after attempt: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit attempt transaction: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// ---- replay -----------------------------------------------------------------------

// ReplayTask implements ports.TaskReplayer with a single atomic optimistic UPDATE.
func (r *Repository) ReplayTask(ctx context.Context, taskID string, expectedVersion int) (domain.DeliveryTask, error) {
	taskUUID, err := uuidParam(taskID)
	if err != nil {
		return domain.DeliveryTask{}, fmt.Errorf("replay task: %w", err)
	}
	task, err := scanTask(r.pool.QueryRow(ctx, `
		UPDATE delivery_tasks
		SET status = 'pending',
		    attempt_count = 0,
		    version = version + 1,
		    next_attempt_at = now(),
		    locked_until = NULL,
		    last_error = NULL,
		    updated_at = now()
		WHERE id = $1 AND version = $2
		RETURNING `+taskColumns,
		taskUUID, expectedVersion))
	if err == nil {
		// Best-effort wakeup; the replay response is already committed and polling will
		// still pick the task up if NOTIFY is lost.
		_ = r.PublishTaskAvailable(ctx)
		return task, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return domain.DeliveryTask{}, fmt.Errorf("replay task: %w", err)
	}

	// Zero rows: either the task does not exist (404) or its version moved on (409).
	var exists bool
	if err := r.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM delivery_tasks WHERE id = $1)`, taskUUID).Scan(&exists); err != nil {
		return domain.DeliveryTask{}, fmt.Errorf("check task existence: %w", err)
	}
	if exists {
		return domain.DeliveryTask{}, domain.ErrVersionConflict
	}
	return domain.DeliveryTask{}, domain.ErrTaskNotFound
}

// ---- reads ------------------------------------------------------------------------

// ListEvents returns the most recent events (newest first) with their tasks.
func (r *Repository) ListEvents(ctx context.Context, limit int) ([]domain.EventWithTasks, error) {
	if limit <= 0 {
		return []domain.EventWithTasks{}, nil
	}
	rows, err := r.pool.Query(ctx, `
		SELECT `+eventColumns+`
		FROM webhook_events
		ORDER BY received_at DESC, id DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}
	events := make([]domain.EventWithTasks, 0, limit)
	for rows.Next() {
		ev, err := scanEvent(rows)
		if err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan event: %w", err)
		}
		events = append(events, domain.EventWithTasks{Event: ev, Tasks: []domain.DeliveryTask{}})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate events: %w", err)
	}

	// At most `limit` (<= 100) small queries; the endpoint is an admin read path.
	for i := range events {
		tasks, err := r.listTasks(ctx, events[i].Event.ID)
		if err != nil {
			return nil, err
		}
		events[i].Tasks = tasks
	}
	return events, nil
}

// GetEvent returns one event with its tasks and every recorded attempt.
func (r *Repository) GetEvent(ctx context.Context, eventID string) (domain.EventDetails, error) {
	eventUUID, err := uuidParam(eventID)
	if err != nil {
		return domain.EventDetails{}, fmt.Errorf("load event: %w", err)
	}
	ev, err := scanEvent(r.pool.QueryRow(ctx, `
		SELECT `+eventColumns+`
		FROM webhook_events
		WHERE id = $1`, eventUUID))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.EventDetails{}, domain.ErrEventNotFound
	}
	if err != nil {
		return domain.EventDetails{}, fmt.Errorf("load event: %w", err)
	}

	details := domain.EventDetails{
		Event:    ev,
		Tasks:    []domain.DeliveryTask{},
		Attempts: []domain.DeliveryAttempt{},
	}
	if details.Tasks, err = r.listTasks(ctx, eventID); err != nil {
		return domain.EventDetails{}, err
	}

	rows, err := r.pool.Query(ctx, `
		SELECT a.id, a.task_id, a.attempt_number, a.worker_id, a.span_id,
		       a.http_status, a.duration_ms, a.error_message, a.created_at
		FROM delivery_attempts a
		JOIN delivery_tasks t ON t.id = a.task_id
		WHERE t.event_id = $1
		ORDER BY a.created_at ASC, a.id ASC`, eventUUID)
	if err != nil {
		return domain.EventDetails{}, fmt.Errorf("list delivery attempts: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var a domain.DeliveryAttempt
		if err := rows.Scan(
			&a.ID, &a.TaskID, &a.AttemptNumber, &a.WorkerID, &a.SpanID,
			&a.HTTPStatus, &a.DurationMs, &a.ErrorMessage, &a.CreatedAt,
		); err != nil {
			return domain.EventDetails{}, fmt.Errorf("scan delivery attempt: %w", err)
		}
		details.Attempts = append(details.Attempts, a)
	}
	if err := rows.Err(); err != nil {
		return domain.EventDetails{}, fmt.Errorf("iterate delivery attempts: %w", err)
	}
	return details, nil
}

// Ping implements ports.ReadinessChecker.
func (r *Repository) Ping(ctx context.Context) error {
	if err := r.pool.Ping(ctx); err != nil {
		return fmt.Errorf("postgres ping: %w", err)
	}
	return nil
}

// PublishTaskAvailable implements ports.TaskAvailabilityPublisher.
func (r *Repository) PublishTaskAvailable(ctx context.Context) error {
	if _, err := r.pool.Exec(ctx, `SELECT pg_notify($1, '')`, taskAvailableChannel); err != nil {
		return fmt.Errorf("notify task availability: %w", err)
	}
	return nil
}

// ListenTaskAvailable implements ports.TaskSignal. It holds one dedicated PostgreSQL
// connection with LISTEN webhook_tasks and calls wake for each notification. On any
// connection error it reconnects with a short backoff; the worker's poll remains the
// source of truth, so a lost notification can never lose a task.
func (r *Repository) ListenTaskAvailable(ctx context.Context, wake func()) error {
	for {
		if ctx.Err() != nil {
			return nil
		}
		pooled, err := r.pool.Acquire(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if !sleepContext(ctx, 500*time.Millisecond) {
				return nil
			}
			continue
		}
		conn := pooled.Hijack() // keep LISTEN off pooled connections
		if _, err := conn.Exec(ctx, `LISTEN `+taskAvailableChannel); err != nil {
			_ = conn.Close(context.WithoutCancel(ctx))
			if !sleepContext(ctx, 500*time.Millisecond) {
				return nil
			}
			continue
		}
		for {
			_, err := conn.WaitForNotification(ctx)
			if err != nil {
				break
			}
			if wake != nil {
				wake()
			}
		}
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		_ = conn.Close(closeCtx)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		if !sleepContext(ctx, 500*time.Millisecond) {
			return nil
		}
	}
}

// QueueStats implements ports.QueueStatsProvider using scrape-time queries. The metrics
// server has its own timeout; errors are returned so the adapter can omit stale values.
func (r *Repository) QueueStats(ctx context.Context) (ports.QueueStats, error) {
	stats := ports.QueueStats{Statuses: map[domain.TaskStatus]int64{}}
	rows, err := r.pool.Query(ctx, `
		SELECT status, count(*)::bigint
		FROM delivery_tasks
		GROUP BY status`)
	if err != nil {
		return ports.QueueStats{}, fmt.Errorf("queue stats by status: %w", err)
	}
	for rows.Next() {
		var status string
		var count int64
		if err := rows.Scan(&status, &count); err != nil {
			rows.Close()
			return ports.QueueStats{}, fmt.Errorf("scan queue stats: %w", err)
		}
		stats.Statuses[domain.TaskStatus(status)] = count
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return ports.QueueStats{}, fmt.Errorf("iterate queue stats: %w", err)
	}

	if err := r.pool.QueryRow(ctx, `
		SELECT count(*)::bigint,
		       COALESCE(MAX(EXTRACT(EPOCH FROM (now() - next_attempt_at))), 0)::float8
		FROM delivery_tasks
		WHERE (status IN ('pending', 'retrying') AND next_attempt_at <= now())
		   OR (status = 'processing' AND locked_until IS NOT NULL AND locked_until < now())`,
	).Scan(&stats.DueTasks, &stats.OldestDueSeconds); err != nil {
		return ports.QueueStats{}, fmt.Errorf("queue due stats: %w", err)
	}
	return stats, nil
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// listTasks returns every task of one event, ordered deterministically.
func (r *Repository) listTasks(ctx context.Context, eventID string) ([]domain.DeliveryTask, error) {
	eventUUID, err := uuidParam(eventID)
	if err != nil {
		return nil, fmt.Errorf("list delivery tasks: %w", err)
	}
	rows, err := r.pool.Query(ctx, `
		SELECT `+taskColumns+`
		FROM delivery_tasks
		WHERE event_id = $1
		ORDER BY target_name ASC, id ASC`, eventUUID)
	if err != nil {
		return nil, fmt.Errorf("list delivery tasks: %w", err)
	}
	defer rows.Close()
	tasks := []domain.DeliveryTask{}
	for rows.Next() {
		task, err := scanTask(rows)
		if err != nil {
			return nil, fmt.Errorf("scan delivery task: %w", err)
		}
		tasks = append(tasks, task)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate delivery tasks: %w", err)
	}
	return tasks, nil
}

// ---- scanning helpers -------------------------------------------------------------

func scanEvent(row rowScanner) (domain.WebhookEvent, error) {
	var (
		ev      domain.WebhookEvent
		rawProv string
		payload []byte
	)
	if err := row.Scan(
		&ev.ID, &rawProv, &ev.ProviderEventID, &ev.EventType, &payload,
		&ev.PayloadHash, &ev.TraceID, &ev.RootSpanID, &ev.ReceivedAt,
	); err != nil {
		return domain.WebhookEvent{}, err
	}
	ev.Provider = domain.Provider(rawProv)
	ev.Payload = append(json.RawMessage(nil), payload...)
	return ev, nil
}

func scanTask(row rowScanner) (domain.DeliveryTask, error) {
	var (
		task   domain.DeliveryTask
		status string
	)
	if err := row.Scan(
		&task.ID, &task.EventID, &task.TargetName, &task.TargetURL, &status,
		&task.AttemptCount, &task.MaxAttempts, &task.Version,
		&task.NextAttemptAt, &task.LockedUntil, &task.LastError, &task.UpdatedAt,
	); err != nil {
		return domain.DeliveryTask{}, err
	}
	task.Status = domain.TaskStatus(status)
	return task, nil
}

// uuidParam converts a canonical UUID string into pgtype.UUID for parameter binding.
// The pgx v5 uuid codec has no built-in Go string encoder, so conversions happen here
// (and produce a clear error instead of an opaque encode failure).
func uuidParam(s string) (pgtype.UUID, error) {
	var u pgtype.UUID
	if err := u.Scan(s); err != nil {
		return pgtype.UUID{}, fmt.Errorf("invalid UUID %q: %w", s, err)
	}
	return u, nil
}
