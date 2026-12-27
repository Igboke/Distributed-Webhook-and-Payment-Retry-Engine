package domain

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestParseProvider(t *testing.T) {
	tests := []struct {
		raw     string
		want    Provider
		wantErr bool
	}{
		{"paystack", ProviderPaystack, false},
		{"stripe", ProviderStripe, false},
		{"  Stripe ", ProviderStripe, false},
		{"PAYSTACK", ProviderPaystack, false},
		{"paypal", "", true},
		{"", "", true},
		{"stripe/extra", "", true},
	}
	for _, tc := range tests {
		got, err := ParseProvider(tc.raw)
		if (err != nil) != tc.wantErr {
			t.Fatalf("ParseProvider(%q) error = %v, wantErr %v", tc.raw, err, tc.wantErr)
		}
		if got != tc.want {
			t.Fatalf("ParseProvider(%q) = %q, want %q", tc.raw, got, tc.want)
		}
		if tc.wantErr && !errors.Is(err, ErrUnknownProvider) {
			t.Fatalf("ParseProvider(%q) error = %v, want ErrUnknownProvider", tc.raw, err)
		}
	}
}

func TestExtractEvent(t *testing.T) {
	tests := []struct {
		name     string
		provider Provider
		body     string
		wantID   string
		wantType string
		wantErr  bool
	}{
		{
			name:     "paystack numeric data.id",
			provider: ProviderPaystack,
			body:     `{"event":"charge.success","data":{"id":302961,"reference":"T684278","amount":10000}}`,
			wantID:   "302961",
			wantType: "charge.success",
		},
		{
			name:     "paystack string data.id",
			provider: ProviderPaystack,
			body:     `{"event":"charge.success","data":{"id":"302961","reference":"T684278"}}`,
			wantID:   "302961",
			wantType: "charge.success",
		},
		{
			name:     "paystack falls back to data.reference",
			provider: ProviderPaystack,
			body:     `{"event":"charge.success","data":{"reference":"T684278"}}`,
			wantID:   "T684278",
			wantType: "charge.success",
		},
		{
			name:     "paystack falls back to top-level id",
			provider: ProviderPaystack,
			body:     `{"id":"evt_custom","event":"charge.success","data":{}}`,
			wantID:   "evt_custom",
			wantType: "charge.success",
		},
		{
			name:     "paystack trims whitespace",
			provider: ProviderPaystack,
			body:     `{"event":" transfer.success ","data":{"id":" 42 "}}`,
			wantID:   "42",
			wantType: "transfer.success",
		},
		{
			name:     "paystack missing event type",
			provider: ProviderPaystack,
			body:     `{"data":{"id":1}}`,
			wantErr:  true,
		},
		{
			name:     "paystack missing identifier",
			provider: ProviderPaystack,
			body:     `{"event":"charge.success","data":{"amount":100}}`,
			wantErr:  true,
		},
		{
			name:     "paystack empty reference not accepted",
			provider: ProviderPaystack,
			body:     `{"event":"charge.success","data":{"reference":"   "}}`,
			wantErr:  true,
		},
		{
			name:     "paystack null data",
			provider: ProviderPaystack,
			body:     `{"event":"charge.success","data":null}`,
			wantErr:  true,
		},
		{
			name:     "stripe standard event",
			provider: ProviderStripe,
			body:     `{"id":"evt_1NxYz","type":"payment_intent.succeeded","data":{"object":{"id":"pi_123","amount":4200}}}`,
			wantID:   "evt_1NxYz",
			wantType: "payment_intent.succeeded",
		},
		{
			name:     "stripe missing id",
			provider: ProviderStripe,
			body:     `{"type":"charge.succeeded"}`,
			wantErr:  true,
		},
		{
			name:     "stripe missing type",
			provider: ProviderStripe,
			body:     `{"id":"evt_1"}`,
			wantErr:  true,
		},
		{
			name:     "stripe non-string id",
			provider: ProviderStripe,
			body:     `{"id":123,"type":"charge.succeeded"}`,
			wantErr:  true,
		},
		{
			name:     "invalid json",
			provider: ProviderStripe,
			body:     `{"id":`,
			wantErr:  true,
		},
		{
			name:     "json array is not an object",
			provider: ProviderStripe,
			body:     `[{"id":"evt_1","type":"x"}]`,
			wantErr:  true,
		},
		{
			name:     "json null is not an object",
			provider: ProviderPaystack,
			body:     `null`,
			wantErr:  true,
		},
		{
			name:     "unknown provider",
			provider: Provider("paypal"),
			body:     `{"id":"evt_1","type":"x"}`,
			wantErr:  true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ExtractEvent(tc.provider, []byte(tc.body))
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ExtractEvent() = %+v, want error", got)
				}
				if !errors.Is(err, ErrInvalidPayload) && !errors.Is(err, ErrUnknownProvider) {
					t.Fatalf("ExtractEvent() error = %v, want ErrInvalidPayload or ErrUnknownProvider", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ExtractEvent() unexpected error: %v", err)
			}
			if got.ProviderEventID != tc.wantID || got.EventType != tc.wantType {
				t.Fatalf("ExtractEvent() = %+v, want id=%q type=%q", got, tc.wantID, tc.wantType)
			}
		})
	}
}

func TestExtractEventLargeNumberPreservesDigits(t *testing.T) {
	// Paystack ids can exceed 2^53; decoding as json.Number must not lose precision.
	got, err := ExtractEvent(ProviderPaystack, []byte(`{"event":"charge.success","data":{"id":1234567890123456789}}`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.ProviderEventID != "1234567890123456789" {
		t.Fatalf("ProviderEventID = %q, want exact digits", got.ProviderEventID)
	}
}

func TestIdentifierValidation(t *testing.T) {
	validTrace := strings.Repeat("ab", 16)
	validSpan := strings.Repeat("cd", 8)
	if !ValidTraceID(validTrace) || ValidTraceID(validTrace[:31]) || ValidTraceID(strings.ToUpper(validTrace)) || ValidTraceID(validTrace+"0") {
		t.Fatal("ValidTraceID failed boundary checks")
	}
	if !ValidSpanID(validSpan) || ValidSpanID(validSpan[:15]) || ValidSpanID(strings.ToUpper(validSpan)) || ValidSpanID(validSpan+"0") {
		t.Fatal("ValidSpanID failed boundary checks")
	}
	validUUID := "123e4567-e89b-12d3-a456-426614174000"
	if !ValidUUID(validUUID) || !ValidUUID(strings.ToUpper(validUUID)) {
		t.Fatal("ValidUUID rejected a canonical UUID")
	}
	for _, bad := range []string{"", "not-a-uuid", validUUID[:35], validUUID + "0", "123e4567_e89b-12d3-a456-426614174000", "123e4567-e89b-12d3-a456-42661417400g"} {
		if ValidUUID(bad) {
			t.Fatalf("ValidUUID(%q) = true, want false", bad)
		}
	}
}

func TestFormatTraceparent(t *testing.T) {
	trace := strings.Repeat("ab", 16)
	span := strings.Repeat("cd", 8)
	if got, want := FormatTraceparent(trace, span, true), "00-"+trace+"-"+span+"-01"; got != want {
		t.Fatalf("FormatTraceparent sampled = %q, want %q", got, want)
	}
	if got, want := FormatTraceparent(trace, span, false), "00-"+trace+"-"+span+"-00"; got != want {
		t.Fatalf("FormatTraceparent unsampled = %q, want %q", got, want)
	}
	for _, pair := range [][2]string{{"bad", span}, {trace, "bad"}, {"", span}} {
		if got := FormatTraceparent(pair[0], pair[1], true); got != "" {
			t.Fatalf("FormatTraceparent(%q, %q) = %q, want empty", pair[0], pair[1], got)
		}
	}
}

func TestNewPendingTask(t *testing.T) {
	now := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	task := NewPendingTask("task-1", "event-1", DeliveryTarget{Name: "orders-service", URL: "http://orders-service:8000/fulfill-order"}, now, 0)
	if task.Status != StatusPending || task.AttemptCount != 0 || task.MaxAttempts != DefaultMaxAttempts || task.Version != 1 {
		t.Fatalf("unexpected defaults: %+v", task)
	}
	if !task.NextAttemptAt.Equal(now) || !task.UpdatedAt.Equal(now) || task.LockedUntil != nil || task.LastError != nil {
		t.Fatalf("unexpected timestamps/nulls: %+v", task)
	}
	if task.TargetName != "orders-service" || task.EventID != "event-1" || task.ID != "task-1" {
		t.Fatalf("unexpected identity fields: %+v", task)
	}
	custom := NewPendingTask("task-2", "event-1", DeliveryTarget{Name: "ledger-service", URL: "http://ledger-service:8000/credit-wallet"}, now, 3)
	if custom.MaxAttempts != 3 {
		t.Fatalf("MaxAttempts = %d, want 3", custom.MaxAttempts)
	}
}

func TestTaskStatus(t *testing.T) {
	valid := []TaskStatus{StatusPending, StatusProcessing, StatusSucceeded, StatusRetrying, StatusDeadLetter}
	for _, s := range valid {
		if !s.Valid() {
			t.Fatalf("%q should be valid", s)
		}
	}
	for _, s := range []TaskStatus{"", "done", "PENDING"} {
		if s.Valid() {
			t.Fatalf("%q should be invalid", s)
		}
	}
	if StatusPending.Terminal() || StatusProcessing.Terminal() || StatusRetrying.Terminal() {
		t.Fatal("pending/processing/retrying must not be terminal")
	}
	if !StatusSucceeded.Terminal() || !StatusDeadLetter.Terminal() {
		t.Fatal("succeeded and dead_letter must be terminal")
	}
}
