package app

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"webhook-engine/internal/domain"
)

const (
	receiverSecret = "whsec_test_secret"
)

var (
	ordersTarget = domain.DeliveryTarget{Name: "orders-service", URL: "http://orders-service:8000/fulfill-order"}
	ledgerTarget = domain.DeliveryTarget{Name: "ledger-service", URL: "http://ledger-service:8000/credit-wallet"}
)

func signPaystack(body []byte, secret string) string {
	mac := hmac.New(sha512.New, []byte(secret))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func signStripe(body []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func newTestReceiver(t *testing.T, repo *fakeIngestor, tracer *fakeTracer, clock *fakeClock, ids *fakeIDs) *ReceiverService {
	t.Helper()
	svc, err := NewReceiverService(repo, tracer, &fakeMetrics{}, clock, ids, ReceiverConfig{
		WebhookSecret: receiverSecret,
		Targets:       []domain.DeliveryTarget{ordersTarget, ledgerTarget},
		MaxAttempts:   domain.DefaultMaxAttempts,
	})
	if err != nil {
		t.Fatalf("NewReceiverService: %v", err)
	}
	return svc
}

const paystackBody = `{"event":"charge.success","data":{"id":302961,"reference":"T684278","status":"success","amount":10000,"currency":"NGN"}}`

func TestReceiveCreatesEventTasksAndRootSpan(t *testing.T) {
	t0 := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	repo := &fakeIngestor{}
	tracer := &fakeTracer{}
	clock := newFakeClock(t0, 25*time.Millisecond)
	ids := &fakeIDs{}
	svc := newTestReceiver(t, repo, tracer, clock, ids)
	body := []byte(paystackBody)

	result, err := svc.Receive(context.Background(), ReceiveInput{
		Provider:  "paystack",
		Body:      body,
		Signature: signPaystack(body, receiverSecret),
	})
	if err != nil {
		t.Fatalf("Receive: %v", err)
	}

	// IDs are requested in order: event UUID, trace ID, root span ID, task UUIDs.
	wantEventID := "00000000-0000-4000-8000-000000000001"
	wantTraceID := strings.Repeat("0", 31) + "2"
	wantRootSpanID := strings.Repeat("0", 15) + "3"
	if result.Duplicate || result.EventID != wantEventID || result.TraceID != wantTraceID {
		t.Fatalf("result = %+v, want event %s trace %s (not duplicate)", result, wantEventID, wantTraceID)
	}

	calls := repo.Calls()
	if len(calls) != 1 {
		t.Fatalf("ingestor calls = %d, want 1", len(calls))
	}
	call := calls[0]
	ev := call.event
	if ev.ID != wantEventID || ev.Provider != domain.ProviderPaystack || ev.ProviderEventID != "302961" ||
		ev.EventType != "charge.success" || ev.TraceID != wantTraceID || ev.RootSpanID != wantRootSpanID {
		t.Fatalf("event identity fields wrong: %+v", ev)
	}
	if ev.PayloadHash != domain.PayloadHash(body) || len(ev.PayloadHash) != 64 {
		t.Fatalf("payload hash = %q, want sha256 of raw body", ev.PayloadHash)
	}
	if string(ev.Payload) != paystackBody {
		t.Fatalf("payload = %s, want raw body preserved", ev.Payload)
	}
	if !ev.ReceivedAt.Equal(t0) {
		t.Fatalf("received_at = %v, want %v", ev.ReceivedAt, t0)
	}

	if len(call.tasks) != 2 {
		t.Fatalf("tasks = %d, want 2 (fan-out)", len(call.tasks))
	}
	wantTaskIDs := []string{
		"00000000-0000-4000-8000-000000000004",
		"00000000-0000-4000-8000-000000000005",
	}
	wantTargets := []domain.DeliveryTarget{ordersTarget, ledgerTarget}
	for i, task := range call.tasks {
		if task.ID != wantTaskIDs[i] || task.EventID != wantEventID {
			t.Fatalf("task[%d] identity = %+v", i, task)
		}
		if task.TargetName != wantTargets[i].Name || task.TargetURL != wantTargets[i].URL {
			t.Fatalf("task[%d] target = %s %s, want %+v", i, task.TargetName, task.TargetURL, wantTargets[i])
		}
		if task.Status != domain.StatusPending || task.AttemptCount != 0 || task.MaxAttempts != domain.DefaultMaxAttempts || task.Version != 1 {
			t.Fatalf("task[%d] initial state = %+v", i, task)
		}
		if !task.NextAttemptAt.Equal(t0) || !task.UpdatedAt.Equal(t0) || task.LockedUntil != nil || task.LastError != nil {
			t.Fatalf("task[%d] initial timestamps = %+v", i, task)
		}
	}

	spans := tracer.Spans()
	if len(spans) != 1 {
		t.Fatalf("spans = %d, want 1 root span", len(spans))
	}
	span := spans[0]
	if span.TraceID != wantTraceID || span.SpanID != wantRootSpanID || span.ParentSpanID != "" {
		t.Fatalf("root span identity = %+v", span)
	}
	if span.Service != domain.ServiceWebhookAPI || span.Operation != "webhook.receive" || span.Status != domain.SpanStatusOK {
		t.Fatalf("root span meta = %+v", span)
	}
	if !span.StartTime.Equal(t0) || !span.EndTime.Equal(t0.Add(25*time.Millisecond)) {
		t.Fatalf("root span timing = %v..%v", span.StartTime, span.EndTime)
	}
	wantTags := map[string]string{
		"provider":       "paystack",
		"event.type":     "charge.success",
		"event.id":       "302961",
		"fanout.targets": "2",
	}
	if !reflect.DeepEqual(span.Tags, wantTags) {
		t.Fatalf("root span tags = %v, want %v", span.Tags, wantTags)
	}
}

func TestReceiveStripeAccepted(t *testing.T) {
	t0 := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	repo := &fakeIngestor{}
	tracer := &fakeTracer{}
	svc := newTestReceiver(t, repo, tracer, newFakeClock(t0, time.Millisecond), &fakeIDs{})
	body := []byte(`{"id":"evt_1NxYz","type":"payment_intent.succeeded","data":{"object":{"id":"pi_123","amount":4200}}}`)

	result, err := svc.Receive(context.Background(), ReceiveInput{
		Provider:  "stripe",
		Body:      body,
		Signature: "sha256=" + signStripe(body, receiverSecret),
	})
	if err != nil {
		t.Fatalf("Receive: %v", err)
	}
	if result.Duplicate {
		t.Fatal("first delivery must not be a duplicate")
	}
	call := repo.Calls()[0]
	if call.event.Provider != domain.ProviderStripe || call.event.ProviderEventID != "evt_1NxYz" || call.event.EventType != "payment_intent.succeeded" {
		t.Fatalf("stripe event = %+v", call.event)
	}
	if len(call.tasks) != 2 {
		t.Fatalf("tasks = %d, want 2", len(call.tasks))
	}
	spans := tracer.Spans()
	if len(spans) != 1 || spans[0].Tags["provider"] != "stripe" || spans[0].Tags["event.id"] != "evt_1NxYz" {
		t.Fatalf("spans = %+v", spans)
	}
}

func TestReceiveDuplicateIgnoredWithoutSpan(t *testing.T) {
	t0 := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	existing := domain.WebhookEvent{ID: "existing-event-id", TraceID: strings.Repeat("e", 32)}
	repo := &fakeIngestor{result: domain.IngestDuplicate, existing: existing}
	tracer := &fakeTracer{}
	svc := newTestReceiver(t, repo, tracer, newFakeClock(t0, time.Millisecond), &fakeIDs{})
	body := []byte(paystackBody)

	result, err := svc.Receive(context.Background(), ReceiveInput{
		Provider:  "paystack",
		Body:      body,
		Signature: signPaystack(body, receiverSecret),
	})
	if err != nil {
		t.Fatalf("Receive: %v", err)
	}
	if !result.Duplicate || result.EventID != existing.ID || result.TraceID != existing.TraceID {
		t.Fatalf("result = %+v, want duplicate referencing existing event/trace", result)
	}
	if len(repo.Calls()) != 1 {
		t.Fatalf("ingestor should still be called once, got %d", len(repo.Calls()))
	}
	if spans := tracer.Spans(); len(spans) != 0 {
		t.Fatalf("duplicate must not emit a new root span, got %+v", spans)
	}
}

func TestReceiveHashConflict(t *testing.T) {
	existing := domain.WebhookEvent{ID: "existing-event-id", TraceID: strings.Repeat("e", 32)}
	repo := &fakeIngestor{result: domain.IngestHashConflict, existing: existing}
	tracer := &fakeTracer{}
	svc := newTestReceiver(t, repo, tracer, newFakeClock(time.Unix(0, 0), time.Millisecond), &fakeIDs{})
	body := []byte(paystackBody)

	result, err := svc.Receive(context.Background(), ReceiveInput{
		Provider:  "paystack",
		Body:      body,
		Signature: signPaystack(body, receiverSecret),
	})
	if !errors.Is(err, domain.ErrHashConflict) {
		t.Fatalf("error = %v, want ErrHashConflict", err)
	}
	if err.Error() != "idempotency key reused with different payload" {
		t.Fatalf("error text = %q, must match the brief's 422 message", err.Error())
	}
	if result != (ReceiveResult{}) {
		t.Fatalf("result = %+v, want zero value", result)
	}
	if spans := tracer.Spans(); len(spans) != 0 {
		t.Fatalf("conflict must not emit a span, got %+v", spans)
	}
}

func TestReceiveRejectsBadSignatureBeforeTouchingStore(t *testing.T) {
	repo := &fakeIngestor{}
	tracer := &fakeTracer{}
	svc := newTestReceiver(t, repo, tracer, newFakeClock(time.Unix(0, 0), time.Millisecond), &fakeIDs{})
	body := []byte(paystackBody)

	cases := []struct {
		name   string
		header string
	}{
		{"missing", ""},
		{"wrong secret", signPaystack(body, "wrong-secret")},
		{"tampered body", signPaystack([]byte(paystackBody+" "), receiverSecret)},
		{"stripe signature on paystack", signStripe(body, receiverSecret)},
		{"garbage", "not-hex"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := svc.Receive(context.Background(), ReceiveInput{Provider: "paystack", Body: body, Signature: tc.header})
			if !errors.Is(err, domain.ErrInvalidSignature) {
				t.Fatalf("error = %v, want ErrInvalidSignature", err)
			}
		})
	}
	if len(repo.Calls()) != 0 {
		t.Fatalf("ingestor must not be called on invalid signature, got %d calls", len(repo.Calls()))
	}
	if len(tracer.Spans()) != 0 {
		t.Fatal("no spans on invalid signature")
	}
}

func TestReceiveRejectsUnknownProvider(t *testing.T) {
	repo := &fakeIngestor{}
	tracer := &fakeTracer{}
	svc := newTestReceiver(t, repo, tracer, newFakeClock(time.Unix(0, 0), time.Millisecond), &fakeIDs{})
	body := []byte(paystackBody)

	_, err := svc.Receive(context.Background(), ReceiveInput{Provider: "paypal", Body: body, Signature: signPaystack(body, receiverSecret)})
	if !errors.Is(err, domain.ErrUnknownProvider) {
		t.Fatalf("error = %v, want ErrUnknownProvider", err)
	}
	if len(repo.Calls()) != 0 || len(tracer.Spans()) != 0 {
		t.Fatal("unknown provider must not touch repo or tracer")
	}
}

func TestReceiveRejectsInvalidPayloadAfterValidSignature(t *testing.T) {
	repo := &fakeIngestor{}
	svc := newTestReceiver(t, repo, &fakeTracer{}, newFakeClock(time.Unix(0, 0), time.Millisecond), &fakeIDs{})
	body := []byte(`{"event":"charge.success","data":{"amount":10000}}`) // no id/reference

	_, err := svc.Receive(context.Background(), ReceiveInput{
		Provider:  "paystack",
		Body:      body,
		Signature: signPaystack(body, receiverSecret),
	})
	if !errors.Is(err, domain.ErrInvalidPayload) {
		t.Fatalf("error = %v, want ErrInvalidPayload", err)
	}
	if len(repo.Calls()) != 0 {
		t.Fatal("invalid payload must not be stored")
	}
}

func TestReceiveWrapsRepositoryErrorAndEmitsNoSpan(t *testing.T) {
	boom := errors.New("connection refused")
	repo := &fakeIngestor{err: boom}
	tracer := &fakeTracer{}
	svc := newTestReceiver(t, repo, tracer, newFakeClock(time.Unix(0, 0), time.Millisecond), &fakeIDs{})
	body := []byte(paystackBody)

	_, err := svc.Receive(context.Background(), ReceiveInput{Provider: "paystack", Body: body, Signature: signPaystack(body, receiverSecret)})
	if !errors.Is(err, boom) {
		t.Fatalf("error = %v, want wrapped repo error", err)
	}
	if len(tracer.Spans()) != 0 {
		t.Fatal("no root span should be emitted when the transaction failed")
	}
}

func TestReceiveCopiesRawBodyIntoEvent(t *testing.T) {
	repo := &fakeIngestor{}
	svc := newTestReceiver(t, repo, &fakeTracer{}, newFakeClock(time.Unix(0, 0), time.Millisecond), &fakeIDs{})
	body := []byte(paystackBody)
	sig := signPaystack(body, receiverSecret)

	if _, err := svc.Receive(context.Background(), ReceiveInput{Provider: "paystack", Body: body, Signature: sig}); err != nil {
		t.Fatalf("Receive: %v", err)
	}
	body[0] = 'X' // caller reuses its buffer after Receive
	call := repo.Calls()[0]
	if string(call.event.Payload) != paystackBody {
		t.Fatal("stored payload aliases the caller's buffer")
	}
	var parsed map[string]any
	if err := json.Unmarshal(call.event.Payload, &parsed); err != nil {
		t.Fatalf("stored payload is not valid JSON: %v", err)
	}
}

func TestReceiveObservesIngestMetricsForEveryOutcome(t *testing.T) {
	existing := domain.WebhookEvent{ID: "existing", TraceID: strings.Repeat("e", 32)}
	cases := []struct {
		name    string
		result  domain.IngestResult
		want    domain.IngestResult
		wantErr bool
	}{
		{"created", domain.IngestCreated, domain.IngestCreated, false},
		{"duplicate", domain.IngestDuplicate, domain.IngestDuplicate, false},
		{"hash conflict", domain.IngestHashConflict, domain.IngestHashConflict, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo := &fakeIngestor{result: tc.result, existing: existing}
			metrics := &fakeMetrics{}
			svc, err := NewReceiverService(repo, &fakeTracer{}, metrics, newFakeClock(time.Unix(0, 0), time.Millisecond), &fakeIDs{}, ReceiverConfig{
				WebhookSecret: receiverSecret,
				Targets:       []domain.DeliveryTarget{ordersTarget},
			})
			if err != nil {
				t.Fatalf("NewReceiverService: %v", err)
			}
			body := []byte(paystackBody)
			_, err = svc.Receive(context.Background(), ReceiveInput{
				Provider: "paystack", Body: body, Signature: signPaystack(body, receiverSecret),
			})
			if (err != nil) != tc.wantErr {
				t.Fatalf("Receive error = %v, wantErr %v", err, tc.wantErr)
			}
			if len(metrics.ingests) != 1 || metrics.ingests[0] != tc.want {
				t.Fatalf("ingest metrics = %v, want [%v]", metrics.ingests, tc.want)
			}
		})
	}
}

func TestNewReceiverServiceValidation(t *testing.T) {
	repo := &fakeIngestor{}
	tracer := &fakeTracer{}
	clock := newFakeClock(time.Unix(0, 0), time.Millisecond)
	ids := &fakeIDs{}
	validCfg := ReceiverConfig{WebhookSecret: receiverSecret, Targets: []domain.DeliveryTarget{ordersTarget}}

	if _, err := NewReceiverService(nil, tracer, &fakeMetrics{}, clock, ids, validCfg); err == nil {
		t.Fatal("expected error for nil ingestor")
	}
	if _, err := NewReceiverService(repo, nil, &fakeMetrics{}, clock, ids, validCfg); err == nil {
		t.Fatal("expected error for nil tracer")
	}
	if _, err := NewReceiverService(repo, tracer, nil, clock, ids, validCfg); err == nil {
		t.Fatal("expected error for nil metrics")
	}
	if _, err := NewReceiverService(repo, tracer, &fakeMetrics{}, nil, ids, validCfg); err == nil {
		t.Fatal("expected error for nil clock")
	}
	if _, err := NewReceiverService(repo, tracer, &fakeMetrics{}, clock, nil, validCfg); err == nil {
		t.Fatal("expected error for nil ids")
	}
	if _, err := NewReceiverService(repo, tracer, &fakeMetrics{}, clock, ids, ReceiverConfig{Targets: []domain.DeliveryTarget{ordersTarget}}); err == nil {
		t.Fatal("expected error for empty secret")
	}
	if _, err := NewReceiverService(repo, tracer, &fakeMetrics{}, clock, ids, ReceiverConfig{WebhookSecret: receiverSecret}); err == nil {
		t.Fatal("expected error for no targets")
	}
	if _, err := NewReceiverService(repo, tracer, &fakeMetrics{}, clock, ids, ReceiverConfig{WebhookSecret: receiverSecret, Targets: []domain.DeliveryTarget{{Name: "orders-service"}}}); err == nil {
		t.Fatal("expected error for target without URL")
	}

	svc, err := NewReceiverService(repo, tracer, &fakeMetrics{}, clock, ids, validCfg)
	if err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	if svc.MaxAttempts() != domain.DefaultMaxAttempts {
		t.Fatalf("MaxAttempts default = %d, want %d", svc.MaxAttempts(), domain.DefaultMaxAttempts)
	}
}
