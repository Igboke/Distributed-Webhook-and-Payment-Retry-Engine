// Package domain holds the pure business types and rules of the webhook engine.
// It has no knowledge of PostgreSQL, HTTP, Traced, or the environment.
package domain

import "errors"

// Sentinel errors that adapters translate into protocol responses.
var (
	ErrUnknownProvider  = errors.New("unknown webhook provider")
	ErrInvalidSignature = errors.New("invalid webhook signature")
	ErrInvalidPayload   = errors.New("invalid webhook payload")
	ErrHashConflict     = errors.New("idempotency key reused with different payload")
	ErrInvalidID        = errors.New("invalid identifier")
	ErrEventNotFound    = errors.New("event not found")
	ErrTaskNotFound     = errors.New("task not found")
	ErrVersionConflict  = errors.New("version conflict")
	ErrInvalidVersion   = errors.New("version must be a positive integer")
)
