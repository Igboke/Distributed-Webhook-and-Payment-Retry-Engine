package domain

import "time"

const (
	// DefaultMaxAttempts is the brief's default retry budget per task.
	DefaultMaxAttempts = 5
	// MaxJitter is the upper bound of the additive retry jitter (0..500ms).
	MaxJitter = 500 * time.Millisecond
	// MaxBackoffExponent caps 2^n so configurations with a huge max_attempts can
	// never overflow time.Duration (2^20 seconds is about 12 days).
	MaxBackoffExponent = 20
)

// BackoffDelay implements the retry schedule from the brief:
//
//	delay = 2^attemptCount seconds + jitter, with jitter in [0, 500ms].
//
// attemptCount is the 1-based attempt that just failed (1 → 2s, 2 → 4s, 3 → 8s, ...).
// Negative attempt counts are treated as 0, jitter is clamped to [0, MaxJitter], and the
// exponent is capped at MaxBackoffExponent. The function is pure: the caller supplies
// jitter from a JitterSource port so tests are deterministic.
func BackoffDelay(attemptCount int, jitter time.Duration) time.Duration {
	if attemptCount < 0 {
		attemptCount = 0
	}
	if attemptCount > MaxBackoffExponent {
		attemptCount = MaxBackoffExponent
	}
	if jitter < 0 {
		jitter = 0
	}
	if jitter > MaxJitter {
		jitter = MaxJitter
	}
	return time.Duration(1<<uint(attemptCount))*time.Second + jitter
}

// FailureStatus decides what a failed attempt means for the task:
// dead_letter once the attempt budget is exhausted, otherwise retrying.
func FailureStatus(attemptCount, maxAttempts int) TaskStatus {
	if attemptCount >= maxAttempts {
		return StatusDeadLetter
	}
	return StatusRetrying
}
