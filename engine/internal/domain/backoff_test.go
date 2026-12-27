package domain

import (
	"testing"
	"time"
)

func TestBackoffDelay(t *testing.T) {
	tests := []struct {
		name    string
		attempt int
		jitter  time.Duration
		want    time.Duration
	}{
		{"attempt 1 zero jitter", 1, 0, 2 * time.Second},
		{"attempt 2 zero jitter", 2, 0, 4 * time.Second},
		{"attempt 3 zero jitter", 3, 0, 8 * time.Second},
		{"attempt 4 zero jitter", 4, 0, 16 * time.Second},
		{"attempt 5 zero jitter", 5, 0, 32 * time.Second},
		{"attempt 1 with 250ms jitter", 1, 250 * time.Millisecond, 2250 * time.Millisecond},
		{"attempt 1 with max jitter", 1, MaxJitter, 2500 * time.Millisecond},
		{"jitter above max is clamped", 1, 5 * time.Second, 2500 * time.Millisecond},
		{"negative jitter becomes zero", 1, -time.Second, 2 * time.Second},
		{"attempt 0 is 1s", 0, 0, time.Second},
		{"negative attempt behaves as 0", -3, 100 * time.Millisecond, 1100 * time.Millisecond},
		{"huge attempt is capped at max exponent", 999, 0, time.Duration(1<<MaxBackoffExponent) * time.Second},
		{"max exponent boundary", MaxBackoffExponent, MaxJitter, time.Duration(1<<MaxBackoffExponent)*time.Second + MaxJitter},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := BackoffDelay(tc.attempt, tc.jitter); got != tc.want {
				t.Fatalf("BackoffDelay(%d, %v) = %v, want %v", tc.attempt, tc.jitter, got, tc.want)
			}
		})
	}
}

func TestNextDelayAndFailureClassification(t *testing.T) {
	if got := NextDelay(2, 100*time.Millisecond, 0); got != 4100*time.Millisecond {
		t.Fatalf("NextDelay without Retry-After = %v, want 4.1s", got)
	}
	if got := NextDelay(2, time.Second, 3*time.Second); got != 3*time.Second {
		t.Fatalf("NextDelay honors Retry-After: %v", got)
	}
	if got := NextDelay(1, 0, 24*time.Hour); got != MaxRetryAfter {
		t.Fatalf("NextDelay cap = %v, want %v", got, MaxRetryAfter)
	}
	if got := NextDelay(1, 0, -time.Second); got != 2*time.Second {
		t.Fatalf("negative Retry-After should fall back to backoff, got %v", got)
	}

	retryable := []int{408, 429, 500, 502, 503, 504, 599}
	for _, code := range retryable {
		if !IsRetryableHTTPStatus(code) {
			t.Fatalf("IsRetryableHTTPStatus(%d) = false, want true", code)
		}
	}
	for _, code := range []int{301, 400, 401, 403, 404, 409, 422, 425} {
		if IsRetryableHTTPStatus(code) {
			t.Fatalf("IsRetryableHTTPStatus(%d) = true, want false", code)
		}
	}
	if got := FailureStatusFor(1, 5, false); got != StatusDeadLetter {
		t.Fatalf("permanent failure should dead-letter immediately, got %s", got)
	}
	if got := FailureStatusFor(1, 5, true); got != StatusRetrying {
		t.Fatalf("transient failure should retry, got %s", got)
	}
	if got := FailureStatusFor(5, 5, true); got != StatusDeadLetter {
		t.Fatalf("exhausted transient failure should dead-letter, got %s", got)
	}
}

func TestBackoffDelaySequenceMatchesBrief(t *testing.T) {
	// Failing attempts 1..4 schedule retries after 2, 4, 8, 16 seconds (plus jitter);
	// attempt 5 exhausts DefaultMaxAttempts and dead-letters instead.
	var total time.Duration
	for attempt := 1; attempt <= 4; attempt++ {
		if got, want := FailureStatus(attempt, DefaultMaxAttempts), StatusRetrying; got != want {
			t.Fatalf("FailureStatus(%d, %d) = %s, want %s", attempt, DefaultMaxAttempts, got, want)
		}
		delay := BackoffDelay(attempt, 0)
		if want := time.Duration(1<<uint(attempt)) * time.Second; delay != want {
			t.Fatalf("attempt %d delay = %v, want %v", attempt, delay, want)
		}
		total += delay
	}
	if total != 30*time.Second {
		t.Fatalf("total backoff for 5 attempts = %v, want 30s", total)
	}
	if got := FailureStatus(5, DefaultMaxAttempts); got != StatusDeadLetter {
		t.Fatalf("FailureStatus(5, 5) = %s, want dead_letter", got)
	}
	if got := FailureStatus(6, DefaultMaxAttempts); got != StatusDeadLetter {
		t.Fatalf("FailureStatus(6, 5) = %s, want dead_letter", got)
	}
	if got := FailureStatus(1, 1); got != StatusDeadLetter {
		t.Fatalf("FailureStatus(1, 1) = %s, want dead_letter", got)
	}
}
