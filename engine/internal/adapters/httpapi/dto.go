package httpapi

import (
	"encoding/json"
	"time"

	"webhook-engine/internal/domain"
)

// Wire DTOs for the admin/inspection API. They are deliberately explicit (instead of
// exposing domain structs directly) so JSON field names and nullability are a stable
// contract and internal refactors do not silently change the API.

type eventDTO struct {
	ID              string          `json:"id"`
	Provider        string          `json:"provider"`
	ProviderEventID string          `json:"provider_event_id"`
	EventType       string          `json:"event_type"`
	Payload         json.RawMessage `json:"payload"`
	PayloadHash     string          `json:"payload_hash"`
	TraceID         string          `json:"trace_id"`
	RootSpanID      string          `json:"root_span_id"`
	ReceivedAt      time.Time       `json:"received_at"`
}

type taskDTO struct {
	ID            string     `json:"id"`
	EventID       string     `json:"event_id"`
	TargetName    string     `json:"target_name"`
	TargetURL     string     `json:"target_url"`
	Status        string     `json:"status"`
	AttemptCount  int        `json:"attempt_count"`
	MaxAttempts   int        `json:"max_attempts"`
	Version       int        `json:"version"`
	NextAttemptAt time.Time  `json:"next_attempt_at"`
	LockedUntil   *time.Time `json:"locked_until"`
	LastError     *string    `json:"last_error"`
	UpdatedAt     time.Time  `json:"updated_at"`
}

type attemptDTO struct {
	ID            string    `json:"id"`
	TaskID        string    `json:"task_id"`
	AttemptNumber int       `json:"attempt_number"`
	WorkerID      string    `json:"worker_id"`
	SpanID        string    `json:"span_id"`
	HTTPStatus    *int      `json:"http_status"`
	DurationMs    int64     `json:"duration_ms"`
	ErrorMessage  *string   `json:"error_message"`
	CreatedAt     time.Time `json:"created_at"`
}

type eventWithTasksDTO struct {
	eventDTO
	DeliveryTasks []taskDTO `json:"delivery_tasks"`
}

func toEventDTO(e domain.WebhookEvent) eventDTO {
	return eventDTO{
		ID:              e.ID,
		Provider:        string(e.Provider),
		ProviderEventID: e.ProviderEventID,
		EventType:       e.EventType,
		Payload:         json.RawMessage(e.Payload),
		PayloadHash:     e.PayloadHash,
		TraceID:         e.TraceID,
		RootSpanID:      e.RootSpanID,
		ReceivedAt:      e.ReceivedAt.UTC(),
	}
}

func toTaskDTO(t domain.DeliveryTask) taskDTO {
	return taskDTO{
		ID:            t.ID,
		EventID:       t.EventID,
		TargetName:    t.TargetName,
		TargetURL:     t.TargetURL,
		Status:        string(t.Status),
		AttemptCount:  t.AttemptCount,
		MaxAttempts:   t.MaxAttempts,
		Version:       t.Version,
		NextAttemptAt: t.NextAttemptAt.UTC(),
		LockedUntil:   utcPtr(t.LockedUntil),
		LastError:     t.LastError,
		UpdatedAt:     t.UpdatedAt.UTC(),
	}
}

func toTaskDTOs(tasks []domain.DeliveryTask) []taskDTO {
	out := make([]taskDTO, 0, len(tasks))
	for _, t := range tasks {
		out = append(out, toTaskDTO(t))
	}
	return out
}

func toAttemptDTO(a domain.DeliveryAttempt) attemptDTO {
	return attemptDTO{
		ID:            a.ID,
		TaskID:        a.TaskID,
		AttemptNumber: a.AttemptNumber,
		WorkerID:      a.WorkerID,
		SpanID:        a.SpanID,
		HTTPStatus:    a.HTTPStatus,
		DurationMs:    a.DurationMs,
		ErrorMessage:  a.ErrorMessage,
		CreatedAt:     a.CreatedAt.UTC(),
	}
}

func toAttemptDTOs(attempts []domain.DeliveryAttempt) []attemptDTO {
	out := make([]attemptDTO, 0, len(attempts))
	for _, a := range attempts {
		out = append(out, toAttemptDTO(a))
	}
	return out
}

func toEventWithTasksDTOs(events []domain.EventWithTasks) []eventWithTasksDTO {
	out := make([]eventWithTasksDTO, 0, len(events))
	for _, e := range events {
		out = append(out, eventWithTasksDTO{
			eventDTO:      toEventDTO(e.Event),
			DeliveryTasks: toTaskDTOs(e.Tasks),
		})
	}
	return out
}

func utcPtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}
