// Package ports declares the interfaces (driven side) that the application core needs
// from the outside world. Adapters implement them; the core never imports adapters.
package ports

import (
	"context"
	"time"

	"webhook-engine/internal/domain"
)

// EventIngestor atomically stores a new event together with its fan-out tasks, or
// reports that the provider event ID already exists (with the same or a different payload).
type EventIngestor interface {
	Ingest(ctx context.Context, event domain.WebhookEvent, tasks []domain.DeliveryTask) (domain.IngestOutcome, error)
}

// TaskQueue is the worker-facing side of the task store.
type TaskQueue interface {
	// ClaimDueTasks atomically claims up to limit due tasks (pending/retrying whose
	// next_attempt_at has passed, or processing tasks whose lease has expired) and
	// returns them with their event data. Each claimed task's AttemptCount has already
	// been incremented and LockedUntil set to now+lease.
	ClaimDueTasks(ctx context.Context, limit int, lease time.Duration) ([]domain.ClaimedTask, error)

	// RecordAttempt writes the attempt audit row and applies the outcome to the task if
	// and only if the task is still processing under the same (version, attempt_count)
	// fence captured at claim time. applied is false when the claim was fenced out
	// (an admin replay or a lease reclaim happened first).
	RecordAttempt(ctx context.Context, outcome domain.AttemptOutcome) (applied bool, err error)
}

// TaskReplayer resets one task for manual redelivery using optimistic locking on version.
type TaskReplayer interface {
	// ReplayTask sets status=pending, attempt_count=0, version=version+1,
	// next_attempt_at=now() only when id and version both match. It returns
	// domain.ErrVersionConflict when the row exists with another version and
	// domain.ErrTaskNotFound when no such task exists.
	ReplayTask(ctx context.Context, taskID string, expectedVersion int) (domain.DeliveryTask, error)
}

// EventReader serves the inspection endpoints.
type EventReader interface {
	// ListEvents returns the most recent events (newest first) with their tasks.
	ListEvents(ctx context.Context, limit int) ([]domain.EventWithTasks, error)
	// GetEvent returns one event with its tasks and every recorded attempt.
	GetEvent(ctx context.Context, eventID string) (domain.EventDetails, error)
}

// ReadinessChecker reports whether the backing store is reachable.
type ReadinessChecker interface {
	Ping(ctx context.Context) error
}

// TaskAvailabilityPublisher emits a best-effort wakeup after a task becomes claimable.
// PostgreSQL uses NOTIFY; the transaction itself remains the source of truth.
type TaskAvailabilityPublisher interface {
	PublishTaskAvailable(ctx context.Context) error
}

// QueueStats is a point-in-time snapshot of delivery queue health.
type QueueStats struct {
	Statuses         map[domain.TaskStatus]int64
	DueTasks         int64
	OldestDueSeconds float64
}

// QueueStatsProvider exposes queue health for Prometheus scrape-time gauges.
type QueueStatsProvider interface {
	QueueStats(ctx context.Context) (QueueStats, error)
}

// EventRepository is the full persistence port. Concrete adapters implement all of it,
// while each application service depends only on the narrow interface it actually uses.
type EventRepository interface {
	EventIngestor
	TaskQueue
	TaskReplayer
	EventReader
	ReadinessChecker
	TaskSignal
	TaskAvailabilityPublisher
	QueueStatsProvider
}
