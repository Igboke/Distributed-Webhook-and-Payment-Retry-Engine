package domain

import "strings"

// ValidTraceID reports whether s is a 32-character lowercase hex trace ID.
func ValidTraceID(s string) bool { return isLowerHex(s, 32) }

// ValidSpanID reports whether s is a 16-character lowercase hex span ID.
func ValidSpanID(s string) bool { return isLowerHex(s, 16) }

func isLowerHex(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// ValidUUID reports whether s has the canonical 8-4-4-4-12 hex UUID shape.
// Both cases are accepted because PostgreSQL accepts both.
func ValidUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if !isHexByte(c) {
				return false
			}
		}
	}
	return true
}

func isHexByte(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

// NormalizeUUID lowercases a canonical UUID string.
func NormalizeUUID(s string) string { return strings.ToLower(s) }

// FormatTraceparent builds a W3C Trace Context header value from a trace ID and parent
// span ID. It returns "" when either ID is malformed so callers never emit invalid trace
// context. The sampled flag is encoded in the low bit of trace-flags.
func FormatTraceparent(traceID, parentSpanID string, sampled bool) string {
	if !ValidTraceID(traceID) || !ValidSpanID(parentSpanID) {
		return ""
	}
	flags := "00"
	if sampled {
		flags = "01"
	}
	return "00-" + traceID + "-" + parentSpanID + "-" + flags
}
