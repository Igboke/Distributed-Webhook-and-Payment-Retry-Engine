package domain

import "time"

// Span status values used by the Traced wire contract.
const (
	SpanStatusOK    = "ok"
	SpanStatusError = "error"
)

// Service names used as the "service" field of emitted spans.
const (
	ServiceWebhookAPI    = "webhook-api"
	ServiceWebhookWorker = "webhook-worker"
)

// Span is one timed operation in a trace. It is transport-agnostic; the traced adapter
// converts it into the JSON wire format with Unix-nanosecond timestamps.
type Span struct {
	TraceID      string
	SpanID       string
	ParentSpanID string // empty for a root span
	Service      string
	Operation    string
	StartTime    time.Time
	EndTime      time.Time
	Status       string // SpanStatusOK or SpanStatusError
	Tags         map[string]string
}
