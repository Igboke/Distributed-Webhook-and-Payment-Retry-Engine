// Package system provides the small infrastructure helpers behind the Clock,
// IDGenerator, and JitterSource ports.
package system

import (
	crand "crypto/rand"
	"encoding/hex"
	"fmt"
	mrand "math/rand/v2"
	"time"

	"webhook-engine/internal/domain"
)

// Clock is the production Clock: real UTC time.
type Clock struct{}

// Now returns the current time in UTC.
func (Clock) Now() time.Time { return time.Now().UTC() }

// IDs generates cryptographically random UUIDv4, trace IDs, and span IDs.
// It is stateless and safe for concurrent use.
type IDs struct{}

// NewUUID returns a canonical lowercase UUID version 4.
func (IDs) NewUUID() string {
	var b [16]byte
	mustRead(b[:])
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // RFC 4122 variant
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// NewTraceID returns 16 random bytes as 32 lowercase hex characters.
func (IDs) NewTraceID() string {
	var b [16]byte
	mustRead(b[:])
	return hex.EncodeToString(b[:])
}

// NewSpanID returns 8 random bytes as 16 lowercase hex characters.
func (IDs) NewSpanID() string {
	var b [8]byte
	mustRead(b[:])
	return hex.EncodeToString(b[:])
}

// Jitter returns an additive retry jitter uniformly in [0, domain.MaxJitter].
type Jitter struct{}

// Jitter implements JitterSource using math/rand/v2's concurrency-safe global source.
func (Jitter) Jitter() time.Duration {
	return time.Duration(mrand.Int64N(int64(domain.MaxJitter) + 1))
}

func mustRead(b []byte) {
	if _, err := crand.Read(b); err != nil {
		// crypto/rand.Read is documented never to fail on supported platforms. If it
		// somehow does, producing weak IDs would be worse than crashing.
		panic(fmt.Sprintf("system: crypto/rand failed: %v", err))
	}
}
