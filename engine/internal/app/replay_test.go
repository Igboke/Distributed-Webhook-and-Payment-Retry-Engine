package app

import (
	"context"
	"errors"
	"strings"
	"testing"

	"webhook-engine/internal/domain"
)

const replayTaskID = "77777777-7777-4777-8777-777777777777"

func TestReplaySuccessPassesNormalizedIDAndVersion(t *testing.T) {
	want := domain.DeliveryTask{ID: replayTaskID, Status: domain.StatusPending, AttemptCount: 0, Version: 4}
	repo := &fakeReplayer{task: want}
	svc, err := NewReplayService(repo)
	if err != nil {
		t.Fatalf("NewReplayService: %v", err)
	}

	got, err := svc.Replay(context.Background(), strings.ToUpper(replayTaskID), 3)
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if got != want {
		t.Fatalf("task = %+v, want %+v", got, want)
	}
	if repo.calls != 1 || repo.lastTaskID != replayTaskID || repo.lastVer != 3 {
		t.Fatalf("repo call = calls %d id %q version %d, want 1 / %q / 3", repo.calls, repo.lastTaskID, repo.lastVer, replayTaskID)
	}
}

func TestReplayRejectsBadInputBeforeRepository(t *testing.T) {
	repo := &fakeReplayer{}
	repo.err = domain.ErrVersionConflict
	svc, _ := NewReplayService(repo)

	tests := []struct {
		name    string
		taskID  string
		version int
		wantErr error
	}{
		{"empty task id", "", 1, domain.ErrInvalidID},
		{"not a uuid", "task-123", 1, domain.ErrInvalidID},
		{"uuid too short", replayTaskID[:35], 1, domain.ErrInvalidID},
		{"zero version", replayTaskID, 0, domain.ErrInvalidVersion},
		{"negative version", replayTaskID, -2, domain.ErrInvalidVersion},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := svc.Replay(context.Background(), tc.taskID, tc.version)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
		})
	}
	if repo.calls != 0 {
		t.Fatalf("repository called %d times for invalid input, want 0", repo.calls)
	}
}

func TestReplayPropagatesOptimisticConflict(t *testing.T) {
	repo := &fakeReplayer{err: domain.ErrVersionConflict}
	svc, _ := NewReplayService(repo)

	_, err := svc.Replay(context.Background(), replayTaskID, 1)
	if !errors.Is(err, domain.ErrVersionConflict) {
		t.Fatalf("error = %v, want ErrVersionConflict", err)
	}
	if err.Error() != "version conflict" {
		t.Fatalf("error text = %q, want %q", err.Error(), "version conflict")
	}
}

func TestReplayPropagatesNotFound(t *testing.T) {
	repo := &fakeReplayer{err: domain.ErrTaskNotFound}
	svc, _ := NewReplayService(repo)

	if _, err := svc.Replay(context.Background(), replayTaskID, 1); !errors.Is(err, domain.ErrTaskNotFound) {
		t.Fatalf("error = %v, want ErrTaskNotFound", err)
	}
}

func TestNewReplayServiceRequiresRepository(t *testing.T) {
	if _, err := NewReplayService(nil); err == nil {
		t.Fatal("expected error for nil repository")
	}
}
