package ports

import (
	"context"
	"time"

	"webhook-engine/internal/domain"
)

// Tracer accepts finished spans. Implementations MUST NOT block the caller on network
// I/O: Record enqueues (or drops) and a background worker exports batches.
type Tracer interface {
	Record(span domain.Span)
}

// NoopTracer discards spans. It is available for tests (and any future config switch
// that wants to run without a Traced instance).
type NoopTracer struct{}

// Record satisfies Tracer.
func (NoopTracer) Record(domain.Span) {}

// Metrics is the application-facing telemetry sink. The Prometheus adapter implements
// it in production; tests use NoopMetrics or a recording fake.
type Metrics interface {
	// ObserveIngest counts one verified webhook outcome (created/duplicate/conflict).
	ObserveIngest(provider string, result domain.IngestResult)
	// ObserveDelivery counts one worker attempt outcome. skipped is true when a circuit
	// breaker deferred the task without making an HTTP call.
	ObserveDelivery(target string, outcome domain.TaskStatus, skipped bool, duration time.Duration)
	// SetCircuitState updates the circuit breaker state gauge (closed/open/half_open).
	SetCircuitState(target, state string)
}

// NoopMetrics discards metrics. It is useful in unit tests and when metrics are disabled.
type NoopMetrics struct{}

func (NoopMetrics) ObserveIngest(string, domain.IngestResult)                      {}
func (NoopMetrics) ObserveDelivery(string, domain.TaskStatus, bool, time.Duration) {}
func (NoopMetrics) SetCircuitState(string, string)                                 {}

// TaskSignal lets the worker react to LISTEN/NOTIFY wakeups from the task store. Polling
// remains the durable fallback; signal delivery is best-effort. Listen must block until
// ctx is cancelled (or return on a permanent error).
type TaskSignal interface {
	ListenTaskAvailable(ctx context.Context, wake func()) error
}

// NoopTaskSignal never wakes the worker (polling only).
type NoopTaskSignal struct{}

func (NoopTaskSignal) ListenTaskAvailable(ctx context.Context, _ func()) error { return ctx.Err() }

// Clock supplies the current time. Injected so domain-relevant time is deterministic in tests.
type Clock interface {
	Now() time.Time
}

// IDGenerator produces the identifiers the engine needs. Implementations must be safe
// for concurrent use and must use a cryptographically secure source.
type IDGenerator interface {
	NewUUID() string    // canonical lowercase UUIDv4 (36 chars)
	NewTraceID() string // 32 lowercase hex characters
	NewSpanID() string  // 16 lowercase hex characters
}

// JitterSource returns an additive retry jitter in [0, domain.MaxJitter].
type JitterSource interface {
	Jitter() time.Duration
}
