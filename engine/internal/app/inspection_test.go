package app

import (
	"context"
	"errors"
	"strings"
	"testing"

	"webhook-engine/internal/domain"
)

const inspectEventID = "88888888-8888-4888-8888-888888888888"

func TestInspectionListLimitPolicy(t *testing.T) {
	reader := &fakeReader{events: []domain.EventWithTasks{{Event: domain.WebhookEvent{ID: inspectEventID}}}}
	svc, err := NewInspectionService(reader)
	if err != nil {
		t.Fatalf("NewInspectionService: %v", err)
	}

	tests := []struct {
		requested int
		want      int
	}{
		{0, DefaultListLimit},
		{-5, DefaultListLimit},
		{1, 1},
		{37, 37},
		{MaxListLimit, MaxListLimit},
		{MaxListLimit + 1, MaxListLimit},
		{100000, MaxListLimit},
	}
	for _, tc := range tests {
		got, err := svc.List(context.Background(), tc.requested)
		if err != nil {
			t.Fatalf("List(%d): %v", tc.requested, err)
		}
		if reader.lastLimit != tc.want {
			t.Fatalf("List(%d) passed limit %d, want %d", tc.requested, reader.lastLimit, tc.want)
		}
		if len(got) != 1 {
			t.Fatalf("List(%d) returned %d events, want 1", tc.requested, len(got))
		}
	}
	if reader.listCalls != len(tests) {
		t.Fatalf("reader calls = %d, want %d", reader.listCalls, len(tests))
	}
}

func TestInspectionListPropagatesError(t *testing.T) {
	boom := errors.New("db unavailable")
	svc, _ := NewInspectionService(&fakeReader{err: boom})
	if _, err := svc.List(context.Background(), 10); !errors.Is(err, boom) {
		t.Fatalf("error = %v, want %v", err, boom)
	}
}

func TestInspectionGetValidatesAndNormalizesID(t *testing.T) {
	reader := &fakeReader{details: domain.EventDetails{Event: domain.WebhookEvent{ID: inspectEventID}}}
	svc, _ := NewInspectionService(reader)

	got, err := svc.Get(context.Background(), strings.ToUpper(inspectEventID))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Event.ID != inspectEventID {
		t.Fatalf("event id = %q", got.Event.ID)
	}
	if reader.lastEventID != inspectEventID {
		t.Fatalf("reader received id %q, want normalized %q", reader.lastEventID, inspectEventID)
	}

	for _, bad := range []string{"", "events/1", inspectEventID + "x", "not-a-uuid"} {
		if _, err := svc.Get(context.Background(), bad); !errors.Is(err, domain.ErrInvalidID) {
			t.Fatalf("Get(%q) error = %v, want ErrInvalidID", bad, err)
		}
	}
	if reader.getCalls != 1 {
		t.Fatalf("reader get calls = %d, want 1 (invalid IDs must not reach the store)", reader.getCalls)
	}
}

func TestInspectionGetPropagatesNotFound(t *testing.T) {
	svc, _ := NewInspectionService(&fakeReader{err: domain.ErrEventNotFound})
	if _, err := svc.Get(context.Background(), inspectEventID); !errors.Is(err, domain.ErrEventNotFound) {
		t.Fatalf("error = %v, want ErrEventNotFound", err)
	}
}

func TestNewInspectionServiceRequiresReader(t *testing.T) {
	if _, err := NewInspectionService(nil); err == nil {
		t.Fatal("expected error for nil reader")
	}
}
