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
	// MaxRetryAfter bounds a downstream Retry-After hint so a misbehaving target
	// cannot park a task for days.
	MaxRetryAfter = 5 * time.Minute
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

// NextDelay picks the retry delay after a transient failure. A positive downstream
// Retry-After hint wins over local exponential backoff, capped at MaxRetryAfter;
// otherwise the brief's 2^attemptCount seconds + jitter schedule is used.
func NextDelay(attemptCount int, jitter, retryAfter time.Duration) time.Duration {
	if retryAfter > 0 {
		if retryAfter > MaxRetryAfter {
			return MaxRetryAfter
		}
		return retryAfter
	}
	return BackoffDelay(attemptCount, jitter)
}

// IsRetryableHTTPStatus classifies a non-2xx downstream status. Only transient
// conditions retry: 408 Request Timeout, 429 Too Many Requests, and 5xx server errors.
// All other 3xx/4xx responses are permanent for this delivery and dead-letter at once.
func IsRetryableHTTPStatus(code int) bool {
	return code == 408 || code == 429 || (code >= 500 && code <= 599)
}

// FailureStatus decides what a failed attempt means for the task when the failure is
// transient: dead_letter once the attempt budget is exhausted, otherwise retrying.
func FailureStatus(attemptCount, maxAttempts int) TaskStatus {
	return FailureStatusFor(attemptCount, maxAttempts, true)
}

// FailureStatusFor is FailureStatus with explicit failure classification: a permanent
// failure dead-letters immediately without burning the remaining attempt budget.
func FailureStatusFor(attemptCount, maxAttempts int, retryable bool) TaskStatus {
	if !retryable || attemptCount >= maxAttempts {
		return StatusDeadLetter
	}
	return StatusRetrying
}
