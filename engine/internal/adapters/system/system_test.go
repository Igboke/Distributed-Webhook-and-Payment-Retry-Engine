package system

import (
	"strings"
	"testing"
	"time"

	"webhook-engine/internal/domain"
)

func TestIDsFormatsAndUniqueness(t *testing.T) {
	var ids IDs
	uuids := map[string]bool{}
	traces := map[string]bool{}
	spans := map[string]bool{}
	for i := 0; i < 500; i++ {
		u := ids.NewUUID()
		tr := ids.NewTraceID()
		sp := ids.NewSpanID()

		if !domain.ValidUUID(u) {
			t.Fatalf("NewUUID produced invalid UUID %q", u)
		}
		if u != strings.ToLower(u) {
			t.Fatalf("NewUUID must be lowercase, got %q", u)
		}
		if u[14] != '4' {
			t.Fatalf("NewUUID version nibble = %c, want 4 (%q)", u[14], u)
		}
		if !strings.ContainsRune("89ab", rune(u[19])) {
			t.Fatalf("NewUUID variant nibble = %c, want 8/9/a/b (%q)", u[19], u)
		}
		if !domain.ValidTraceID(tr) {
			t.Fatalf("NewTraceID produced invalid trace ID %q", tr)
		}
		if !domain.ValidSpanID(sp) {
			t.Fatalf("NewSpanID produced invalid span ID %q", sp)
		}
		if uuids[u] || traces[tr] || spans[sp] {
			t.Fatalf("collision detected at iteration %d", i)
		}
		uuids[u], traces[tr], spans[sp] = true, true, true
	}
}

func TestJitterWithinBounds(t *testing.T) {
	var j Jitter
	seenNonZero := false
	for i := 0; i < 2000; i++ {
		d := j.Jitter()
		if d < 0 || d > domain.MaxJitter {
			t.Fatalf("Jitter() = %v, want within [0, %v]", d, domain.MaxJitter)
		}
		if d > 0 {
			seenNonZero = true
		}
	}
	if !seenNonZero {
		t.Fatal("Jitter never returned a non-zero value in 2000 samples")
	}
}

func TestClockIsUTC(t *testing.T) {
	now := (Clock{}).Now()
	if now.Location() != time.UTC {
		t.Fatalf("Clock.Now location = %v, want UTC", now.Location())
	}
	if d := time.Since(now); d < -time.Second || d > time.Second {
		t.Fatalf("Clock.Now is not close to real time: delta %v", d)
	}
}
