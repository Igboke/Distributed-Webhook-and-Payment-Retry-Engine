package app

import (
	"context"
	"errors"

	"webhook-engine/internal/domain"
	"webhook-engine/internal/ports"
)

const (
	// DefaultListLimit is used when the caller does not provide a limit.
	DefaultListLimit = 20
	// MaxListLimit caps how many events one listing request may return.
	MaxListLimit = 100
)

// InspectionService provides validated, read-only views for the admin endpoints.
type InspectionService struct {
	reader ports.EventReader
}

// NewInspectionService constructs the inspection use case.
func NewInspectionService(reader ports.EventReader) (*InspectionService, error) {
	if reader == nil {
		return nil, errors.New("inspection: event reader is required")
	}
	return &InspectionService{reader: reader}, nil
}

// List returns recent events with their tasks. Non-positive limits become
// DefaultListLimit; limits above MaxListLimit are clamped.
func (s *InspectionService) List(ctx context.Context, limit int) ([]domain.EventWithTasks, error) {
	if limit <= 0 {
		limit = DefaultListLimit
	}
	if limit > MaxListLimit {
		limit = MaxListLimit
	}
	return s.reader.ListEvents(ctx, limit)
}

// Get returns one event with its tasks and delivery attempts. A malformed UUID is
// rejected before touching the store.
func (s *InspectionService) Get(ctx context.Context, eventID string) (domain.EventDetails, error) {
	if !domain.ValidUUID(eventID) {
		return domain.EventDetails{}, domain.ErrInvalidID
	}
	return s.reader.GetEvent(ctx, domain.NormalizeUUID(eventID))
}
