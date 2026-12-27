package ports

import (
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
