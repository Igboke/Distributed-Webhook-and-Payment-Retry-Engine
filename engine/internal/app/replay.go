package app

import (
	"context"
	"errors"

	"webhook-engine/internal/domain"
	"webhook-engine/internal/ports"
)

// ReplayService validates admin replay requests and delegates the optimistic update.
type ReplayService struct {
	repo ports.TaskReplayer
}

// NewReplayService constructs the replay use case.
func NewReplayService(repo ports.TaskReplayer) (*ReplayService, error) {
	if repo == nil {
		return nil, errors.New("replay: task replayer is required")
	}
	return &ReplayService{repo: repo}, nil
}

// Replay resets a task to pending with attempt_count=0 when expectedVersion matches the
// stored version, incrementing version so concurrent/stale replays fail with
// domain.ErrVersionConflict. Malformed IDs and non-positive versions are rejected here
// (domain.ErrInvalidID, domain.ErrInvalidVersion) so the HTTP edge stays dumb.
func (s *ReplayService) Replay(ctx context.Context, taskID string, expectedVersion int) (domain.DeliveryTask, error) {
	if !domain.ValidUUID(taskID) {
		return domain.DeliveryTask{}, domain.ErrInvalidID
	}
	if expectedVersion < 1 {
		return domain.DeliveryTask{}, domain.ErrInvalidVersion
	}
	return s.repo.ReplayTask(ctx, domain.NormalizeUUID(taskID), expectedVersion)
}
