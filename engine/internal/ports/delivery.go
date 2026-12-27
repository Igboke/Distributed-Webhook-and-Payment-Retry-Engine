package ports

import (
	"context"
	"time"
)

// DeliveryRequest is everything needed to POST one event payload to one downstream target.
type DeliveryRequest struct {
	URL        string
	Payload    []byte
	TargetName string
	EventID    string
	EventType  string
	Provider   string
	TraceID    string
	// ParentSpanID is the worker's attempt span ID. It is sent as X-Parent-Span-Id so the
	// target's child span hangs under the worker's delivery span.
	ParentSpanID   string
	IdempotencyKey string
}

// DeliveryResponse is the downstream's HTTP response. StatusCode is zero only if the
// request never produced a response (in which case Deliver returns a non-nil error).
// RetryAfter is the parsed downstream Retry-After hint (0 when absent/invalid/past).
type DeliveryResponse struct {
	StatusCode int
	Body       string
	RetryAfter time.Duration
}

// TargetDeliverer performs one HTTP delivery attempt. Non-2xx responses are returned as
// a DeliveryResponse (not an error); transport failures and timeouts are errors.
type TargetDeliverer interface {
	Deliver(ctx context.Context, req DeliveryRequest) (DeliveryResponse, error)
}
