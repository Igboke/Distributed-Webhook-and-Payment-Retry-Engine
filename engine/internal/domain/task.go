package domain

import (
	"encoding/json"
	"time"
)

// TaskStatus is the lifecycle state of a delivery task.
type TaskStatus string

const (
	StatusPending    TaskStatus = "pending"
	StatusProcessing TaskStatus = "processing"
	StatusSucceeded  TaskStatus = "succeeded"
	StatusRetrying   TaskStatus = "retrying"
	StatusDeadLetter TaskStatus = "dead_letter"
)

// Valid reports whether s is one of the five defined task states.
func (s TaskStatus) Valid() bool {
	switch s {
	case StatusPending, StatusProcessing, StatusSucceeded, StatusRetrying, StatusDeadLetter:
		return true
	default:
		return false
	}
}

// Terminal reports whether no automatic retry will happen from this state.
func (s TaskStatus) Terminal() bool {
	return s == StatusSucceeded || s == StatusDeadLetter
}

// DeliveryTarget is one downstream destination for an event (name + absolute URL).
type DeliveryTarget struct {
	Name string
	URL  string
}

// DeliveryTask is one unit of fan-out work: deliver one event to one target.
type DeliveryTask struct {
	ID            string
	EventID       string
	TargetName    string
	TargetURL     string
	Status        TaskStatus
	AttemptCount  int
	MaxAttempts   int
	Version       int
	NextAttemptAt time.Time
	LockedUntil   *time.Time
	LastError     *string
	UpdatedAt     time.Time
}

// NewPendingTask builds a fresh, immediately-due delivery task.
func NewPendingTask(id, eventID string, target DeliveryTarget, now time.Time, maxAttempts int) DeliveryTask {
	if maxAttempts <= 0 {
		maxAttempts = DefaultMaxAttempts
	}
	return DeliveryTask{
		ID:            id,
		EventID:       eventID,
		TargetName:    target.Name,
		TargetURL:     target.URL,
		Status:        StatusPending,
		AttemptCount:  0,
		MaxAttempts:   maxAttempts,
		Version:       1,
		NextAttemptAt: now,
		UpdatedAt:     now,
	}
}

// DeliveryAttempt is the immutable audit record of one HTTP delivery call.
type DeliveryAttempt struct {
	ID            string
	TaskID        string
	AttemptNumber int
	WorkerID      string
	SpanID        string
	HTTPStatus    *int
	DurationMs    int64
	ErrorMessage  *string
	CreatedAt     time.Time
}

// ClaimedTask is a task returned by a successful claim together with the event data
// needed to deliver it and emit its span.
type ClaimedTask struct {
	Task            DeliveryTask
	TraceID         string
	RootSpanID      string
	EventType       string
	Provider        Provider
	ProviderEventID string
	Payload         json.RawMessage
}

// AttemptOutcome is what the worker wants to persist after attempting a delivery.
// Version and AttemptNumber are the fencing values captured when the task was claimed.
type AttemptOutcome struct {
	AttemptID     string
	TaskID        string
	Version       int
	AttemptNumber int
	WorkerID      string
	SpanID        string
	// Status must be one of StatusSucceeded, StatusRetrying, or StatusDeadLetter.
	Status     TaskStatus
	HTTPStatus *int
	Duration   time.Duration
	// Skipped marks a circuit-breaker deferral: no HTTP call happened, so no audit row
	// is inserted and attempt_count is decremented (the retry budget is not consumed).
	Skipped       bool
	ErrorMessage  string // empty is stored as NULL
	NextAttemptAt time.Time
	CompletedAt   time.Time
}

// EventWithTasks is an event plus the current state of each of its delivery tasks.
type EventWithTasks struct {
	Event WebhookEvent
	Tasks []DeliveryTask
}

// EventDetails is the full inspection view of one event.
type EventDetails struct {
	Event    WebhookEvent
	Tasks    []DeliveryTask
	Attempts []DeliveryAttempt
}
