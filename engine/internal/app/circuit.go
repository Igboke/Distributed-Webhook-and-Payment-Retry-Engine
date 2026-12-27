package app

import (
	"sync"
	"time"

	"webhook-engine/internal/ports"
)

// Circuit breaker states exposed as metrics labels.
const (
	CircuitClosed   = "closed"
	CircuitOpen     = "open"
	CircuitHalfOpen = "half_open"
)

type circuitEntry struct {
	failures  int
	openUntil time.Time
	halfOpen  bool
	lastState string
}

// circuitBreaker is a per-worker, per-target breaker that stops hammering a failing
// target. It is intentionally in-process: each worker replica protects itself, and
// correctness never depends on breaker state (the task store remains authoritative).
//
// Closed -> Open after threshold consecutive transient failures for cooldown.
// Open -> HalfOpen after cooldown, allowing exactly one probe request.
// HalfOpen -> Closed on success (or a permanent 4xx proving the target is reachable);
// HalfOpen -> Open if the probe fails transiently.
type circuitBreaker struct {
	mu        sync.Mutex
	threshold int
	cooldown  time.Duration
	metrics   ports.Metrics
	entries   map[string]*circuitEntry
}

func newCircuitBreaker(threshold int, cooldown time.Duration, metrics ports.Metrics) *circuitBreaker {
	if metrics == nil {
		metrics = ports.NoopMetrics{}
	}
	return &circuitBreaker{
		threshold: threshold,
		cooldown:  cooldown,
		metrics:   metrics,
		entries:   make(map[string]*circuitEntry),
	}
}

// allow reports whether one request for target may proceed now. When it may not,
// retryAt is when the next request should be considered. A half-open probe is granted
// to one caller at a time; other callers get a short retry hint.
func (b *circuitBreaker) allow(target string, now time.Time) (allowed bool, retryAt time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	entry := b.entry(target)
	if entry.openUntil.IsZero() {
		return true, time.Time{}
	}
	if now.Before(entry.openUntil) {
		return false, entry.openUntil
	}
	if entry.halfOpen {
		return false, now.Add(time.Second)
	}
	entry.halfOpen = true
	b.setState(target, entry, CircuitHalfOpen)
	return true, time.Time{}
}

// record feeds the result of an actual delivery attempt back into the breaker. success
// closes/resets it; transient failures may open it; permanent target rejections reset
// it because the target is reachable and answering deliberately.
func (b *circuitBreaker) record(target string, now time.Time, success, transient bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	entry := b.entry(target)
	wasHalfOpen := entry.halfOpen
	switch {
	case success:
		entry.failures = 0
		entry.openUntil = time.Time{}
		entry.halfOpen = false
		b.setState(target, entry, CircuitClosed)
	case !transient:
		// The target is up and rejected this delivery permanently (e.g. 422). That is
		// not a target outage; close the breaker and let the task dead-letter normally.
		entry.failures = 0
		entry.openUntil = time.Time{}
		entry.halfOpen = false
		b.setState(target, entry, CircuitClosed)
	default:
		entry.failures++
		entry.halfOpen = false
		if wasHalfOpen || entry.failures >= b.threshold {
			entry.openUntil = now.Add(b.cooldown)
			b.setState(target, entry, CircuitOpen)
		}
	}
}

func (b *circuitBreaker) entry(target string) *circuitEntry {
	entry, ok := b.entries[target]
	if !ok {
		entry = &circuitEntry{lastState: CircuitClosed}
		b.entries[target] = entry
	}
	return entry
}

func (b *circuitBreaker) setState(target string, entry *circuitEntry, state string) {
	if entry.lastState == state {
		return
	}
	entry.lastState = state
	b.metrics.SetCircuitState(target, state)
}

// state returns the current breaker state for tests/diagnostics.
func (b *circuitBreaker) state(target string, now time.Time) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	entry := b.entry(target)
	if entry.openUntil.IsZero() {
		return CircuitClosed
	}
	if now.Before(entry.openUntil) {
		return CircuitOpen
	}
	return CircuitHalfOpen
}
