package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"webhook-engine/internal/domain"
	"webhook-engine/internal/ports"
)

var (
	workerStart = time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	workerTrace = strings.Repeat("a", 32)
	workerRoot  = strings.Repeat("b", 16)
	ordersURL   = "http://orders-service:8000/fulfill-order"
	ledgerURL   = "http://ledger-service:8000/credit-wallet"
)

const ordersTaskID = "11111111-1111-4111-8111-111111111111"

func claimedTask(taskID, target, url string, attempt, maxAttempts int) domain.ClaimedTask {
	locked := workerStart.Add(30 * time.Second)
	return domain.ClaimedTask{
		Task: domain.DeliveryTask{
			ID:            taskID,
			EventID:       "22222222-2222-4222-8222-222222222222",
			TargetName:    target,
			TargetURL:     url,
			Status:        domain.StatusProcessing,
			AttemptCount:  attempt,
			MaxAttempts:   maxAttempts,
			Version:       2,
			NextAttemptAt: workerStart,
			LockedUntil:   &locked,
			UpdatedAt:     workerStart.Add(5 * time.Second),
		},
		TraceID:         workerTrace,
		RootSpanID:      workerRoot,
		EventType:       "charge.success",
		Provider:        domain.ProviderPaystack,
		ProviderEventID: "302961",
		Payload:         json.RawMessage(`{"event":"charge.success","data":{"id":302961}}`),
	}
}

func newWorkerForTest(t *testing.T, queue *fakeQueue, deliverer *fakeDeliverer, tracer *fakeTracer, clock *fakeClock, jitter time.Duration, mutate func(*WorkerConfig)) *DispatcherWorker {
	t.Helper()
	cfg := WorkerConfig{
		WorkerID:                "worker-test",
		BatchSize:               10,
		PollInterval:            time.Millisecond,
		Lease:                   30 * time.Second,
		TaskTimeout:             20 * time.Second,
		CircuitFailureThreshold: 5,
		CircuitCooldown:         10 * time.Second,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	worker, err := NewDispatcherWorker(queue, deliverer, tracer, &fakeMetrics{}, ports.NoopTaskSignal{}, clock, &fakeIDs{}, fixedJitter(jitter), discardLogger(), cfg)
	if err != nil {
		t.Fatalf("NewDispatcherWorker: %v", err)
	}
	return worker
}

func TestDeliverSuccess(t *testing.T) {
	task := claimedTask(ordersTaskID, "orders-service", ordersURL, 1, 5)
	queue := newFakeQueue([]domain.ClaimedTask{task})
	deliverer := &fakeDeliverer{}
	tracer := &fakeTracer{}
	clock := newFakeClock(workerStart, 100*time.Millisecond)
	worker := newWorkerForTest(t, queue, deliverer, tracer, clock, 0, nil)

	claimed, err := worker.ProcessBatch(context.Background())
	if err != nil {
		t.Fatalf("ProcessBatch: %v", err)
	}
	if claimed != 1 {
		t.Fatalf("claimed = %d, want 1", claimed)
	}
	if queue.lastLimit != 10 || queue.lastLease != 30*time.Second {
		t.Fatalf("claim args = limit %d lease %v, want 10 and 30s", queue.lastLimit, queue.lastLease)
	}

	// Request shape: URL, payload, trace headers, idempotency key.
	reqs := deliverer.Requests()
	if len(reqs) != 1 {
		t.Fatalf("delivery requests = %d, want 1", len(reqs))
	}
	req := reqs[0]
	wantSpanID := "0000000000000001" // first generated ID in the worker: attempt span ID
	if req.URL != ordersURL || req.TargetName != "orders-service" || req.IdempotencyKey != ordersTaskID {
		t.Fatalf("request routing fields = %+v", req)
	}
	if req.TraceID != workerTrace || req.ParentSpanID != wantSpanID {
		t.Fatalf("request trace fields = trace %q parent %q, want %q / %q", req.TraceID, req.ParentSpanID, workerTrace, wantSpanID)
	}
	if string(req.Payload) != string(task.Payload) || req.EventID != task.Task.EventID || req.EventType != "charge.success" || req.Provider != "paystack" {
		t.Fatalf("request payload fields = %+v", req)
	}

	// Persisted outcome.
	outcomes := queue.Outcomes()
	if len(outcomes) != 1 {
		t.Fatalf("recorded outcomes = %d, want 1", len(outcomes))
	}
	out := outcomes[0]
	if out.Status != domain.StatusSucceeded || out.TaskID != ordersTaskID || out.WorkerID != "worker-test" {
		t.Fatalf("outcome identity/status = %+v", out)
	}
	if out.Version != 2 || out.AttemptNumber != 1 {
		t.Fatalf("outcome fence = version %d attempt %d, want 2 and 1", out.Version, out.AttemptNumber)
	}
	if out.AttemptID != "00000000-0000-4000-8000-000000000002" || out.SpanID != wantSpanID {
		t.Fatalf("outcome IDs = %+v", out)
	}
	if out.HTTPStatus == nil || *out.HTTPStatus != 200 {
		t.Fatalf("outcome http status = %v, want 200", out.HTTPStatus)
	}
	if out.Duration != 100*time.Millisecond || out.ErrorMessage != "" || !out.NextAttemptAt.IsZero() {
		t.Fatalf("outcome timing/error = %+v", out)
	}
	if !out.CompletedAt.Equal(workerStart.Add(100 * time.Millisecond)) {
		t.Fatalf("outcome completed_at = %v", out.CompletedAt)
	}

	// Emitted worker span.
	spans := tracer.Spans()
	if len(spans) != 1 {
		t.Fatalf("spans = %d, want 1", len(spans))
	}
	span := spans[0]
	if span.TraceID != workerTrace || span.SpanID != wantSpanID || span.ParentSpanID != workerRoot {
		t.Fatalf("worker span identity = %+v", span)
	}
	if span.Service != domain.ServiceWebhookWorker || span.Operation != "deliver.orders-service" || span.Status != domain.SpanStatusOK {
		t.Fatalf("worker span meta = %+v", span)
	}
	if !span.StartTime.Equal(workerStart) || !span.EndTime.Equal(workerStart.Add(100*time.Millisecond)) {
		t.Fatalf("worker span timing = %v..%v", span.StartTime, span.EndTime)
	}
	wantTags := map[string]string{
		"attempt":      "1",
		"max_attempts": "5",
		"worker_id":    "worker-test",
		"http.status":  "200",
		"task.id":      ordersTaskID,
		"event.type":   "charge.success",
		"task.outcome": "succeeded",
	}
	if len(span.Tags) != len(wantTags) {
		t.Fatalf("worker span tags = %v, want %v", span.Tags, wantTags)
	}
	for k, v := range wantTags {
		if span.Tags[k] != v {
			t.Fatalf("worker span tag %q = %q, want %q", k, span.Tags[k], v)
		}
	}
}

func TestDeliverFailureSchedulesBackoffOrDeadLetters(t *testing.T) {
	tests := []struct {
		name         string
		attempt      int
		maxAttempts  int
		jitter       time.Duration
		wantStatus   domain.TaskStatus
		wantNextWait time.Duration
	}{
		{"attempt 1 non-2xx -> retry in ~2s", 1, 5, 0, domain.StatusRetrying, 2 * time.Second},
		{"attempt 2 non-2xx -> retry in ~4s + jitter", 2, 5, 250 * time.Millisecond, domain.StatusRetrying, 4250 * time.Millisecond},
		{"attempt 4 non-2xx -> retry in ~16s + max jitter", 4, 5, 500 * time.Millisecond, domain.StatusRetrying, 16*time.Second + 500*time.Millisecond},
		{"attempt 5 non-2xx -> dead letter", 5, 5, 500 * time.Millisecond, domain.StatusDeadLetter, 0},
		{"maxAttempts 1 -> dead letter on first failure", 1, 1, 0, domain.StatusDeadLetter, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			task := claimedTask(ordersTaskID, "orders-service", ordersURL, tc.attempt, tc.maxAttempts)
			queue := newFakeQueue([]domain.ClaimedTask{task})
			deliverer := &fakeDeliverer{fn: func(context.Context, ports.DeliveryRequest) (ports.DeliveryResponse, error) {
				return ports.DeliveryResponse{StatusCode: 503, Body: "  chaos: injected failure  \n"}, nil
			}}
			tracer := &fakeTracer{}
			clock := newFakeClock(workerStart, 100*time.Millisecond)
			worker := newWorkerForTest(t, queue, deliverer, tracer, clock, tc.jitter, nil)

			if _, err := worker.ProcessBatch(context.Background()); err != nil {
				t.Fatalf("ProcessBatch: %v", err)
			}
			out := queue.Outcomes()[0]
			if out.Status != tc.wantStatus {
				t.Fatalf("status = %s, want %s", out.Status, tc.wantStatus)
			}
			if out.HTTPStatus == nil || *out.HTTPStatus != 503 {
				t.Fatalf("http status = %v, want 503", out.HTTPStatus)
			}
			if out.ErrorMessage != `non-2xx response: HTTP 503: chaos: injected failure` {
				t.Fatalf("error message = %q", out.ErrorMessage)
			}
			end := workerStart.Add(100 * time.Millisecond)
			if tc.wantNextWait == 0 {
				if !out.NextAttemptAt.IsZero() {
					t.Fatalf("dead letter must not schedule a next attempt, got %v", out.NextAttemptAt)
				}
			} else if got, want := out.NextAttemptAt, end.Add(tc.wantNextWait); !got.Equal(want) {
				t.Fatalf("next_attempt_at = %v, want %v", got, want)
			}

			spans := tracer.Spans()
			if len(spans) != 1 {
				t.Fatalf("spans = %d, want 1", len(spans))
			}
			span := spans[0]
			if span.Status != domain.SpanStatusError {
				t.Fatalf("span status = %s, want error", span.Status)
			}
			if span.Tags["http.status"] != "503" || !strings.Contains(span.Tags["error"], "HTTP 503") {
				t.Fatalf("span tags = %v", span.Tags)
			}
			if span.Tags["attempt"] != strconv.Itoa(tc.attempt) {
				t.Fatalf("span attempt tag = %q, want %d", span.Tags["attempt"], tc.attempt)
			}
		})
	}
}

func TestDeliverTransportErrorRetriesWithoutHTTPStatus(t *testing.T) {
	task := claimedTask(ordersTaskID, "orders-service", ordersURL, 1, 5)
	queue := newFakeQueue([]domain.ClaimedTask{task})
	deliverer := &fakeDeliverer{fn: func(context.Context, ports.DeliveryRequest) (ports.DeliveryResponse, error) {
		return ports.DeliveryResponse{}, errors.New("context deadline exceeded (Client.Timeout exceeded while awaiting headers)")
	}}
	tracer := &fakeTracer{}
	clock := newFakeClock(workerStart, 100*time.Millisecond)
	worker := newWorkerForTest(t, queue, deliverer, tracer, clock, 400*time.Millisecond, nil)

	if _, err := worker.ProcessBatch(context.Background()); err != nil {
		t.Fatalf("ProcessBatch: %v", err)
	}
	out := queue.Outcomes()[0]
	if out.Status != domain.StatusRetrying || out.HTTPStatus != nil {
		t.Fatalf("outcome = %+v, want retrying with nil http status", out)
	}
	if !strings.HasPrefix(out.ErrorMessage, "delivery error: context deadline exceeded") {
		t.Fatalf("error message = %q", out.ErrorMessage)
	}
	if want := workerStart.Add(100*time.Millisecond + 2400*time.Millisecond); !out.NextAttemptAt.Equal(want) {
		t.Fatalf("next_attempt_at = %v, want %v", out.NextAttemptAt, want)
	}
	span := tracer.Spans()[0]
	if span.Status != domain.SpanStatusError {
		t.Fatalf("span status = %s, want error", span.Status)
	}
	if _, has := span.Tags["http.status"]; has {
		t.Fatalf("transport error span must not claim an http.status: %v", span.Tags)
	}
	if !strings.Contains(span.Tags["error"], "context deadline exceeded") {
		t.Fatalf("span error tag = %q", span.Tags["error"])
	}
}

func TestDeliverSuccessOnLaterAttemptsSucceeds(t *testing.T) {
	task := claimedTask(ledgerTaskID, "ledger-service", ledgerURL, 3, 5)
	queue := newFakeQueue([]domain.ClaimedTask{task})
	deliverer := &fakeDeliverer{} // default 200
	tracer := &fakeTracer{}
	worker := newWorkerForTest(t, queue, deliverer, tracer, newFakeClock(workerStart, 50*time.Millisecond), 0, nil)

	if _, err := worker.ProcessBatch(context.Background()); err != nil {
		t.Fatalf("ProcessBatch: %v", err)
	}
	out := queue.Outcomes()[0]
	if out.Status != domain.StatusSucceeded || out.HTTPStatus == nil || *out.HTTPStatus != 200 {
		t.Fatalf("outcome = %+v, want succeeded/200", out)
	}
	if out.AttemptNumber != 3 || out.ErrorMessage != "" || !out.NextAttemptAt.IsZero() {
		t.Fatalf("outcome fence/error = %+v", out)
	}
	span := tracer.Spans()[0]
	if span.Operation != "deliver.ledger-service" || span.Status != domain.SpanStatusOK || span.Tags["attempt"] != "3" {
		t.Fatalf("span = %+v", span)
	}
}

const ledgerTaskID = "33333333-3333-4333-8333-333333333333"

func TestDeliverStaleFenceStillRecordsAttemptAndSpan(t *testing.T) {
	task := claimedTask(ordersTaskID, "orders-service", ordersURL, 2, 5)
	queue := newFakeQueue([]domain.ClaimedTask{task})
	queue.recordResult = false // simulate: replay/reclaim changed the row before we wrote back
	deliverer := &fakeDeliverer{}
	tracer := &fakeTracer{}
	worker := newWorkerForTest(t, queue, deliverer, tracer, newFakeClock(workerStart, 10*time.Millisecond), 0, nil)

	claimed, err := worker.ProcessBatch(context.Background())
	if err != nil || claimed != 1 {
		t.Fatalf("ProcessBatch = (%d, %v), want (1, nil)", claimed, err)
	}
	if len(queue.Outcomes()) != 1 {
		t.Fatalf("stale attempt must still be recorded in the audit log, got %d outcomes", len(queue.Outcomes()))
	}
	spans := tracer.Spans()
	if len(spans) != 1 || spans[0].Status != domain.SpanStatusOK {
		t.Fatalf("stale attempt should still emit its actual HTTP span, got %+v", spans)
	}
}

func TestProcessBatchEmptyQueueAndClaimError(t *testing.T) {
	t.Run("empty queue", func(t *testing.T) {
		queue := newFakeQueue()
		deliverer := &fakeDeliverer{}
		worker := newWorkerForTest(t, queue, deliverer, &fakeTracer{}, newFakeClock(workerStart, time.Millisecond), 0, nil)
		claimed, err := worker.ProcessBatch(context.Background())
		if err != nil || claimed != 0 {
			t.Fatalf("ProcessBatch = (%d, %v), want (0, nil)", claimed, err)
		}
		if len(deliverer.Requests()) != 0 {
			t.Fatal("no deliveries expected for an empty queue")
		}
		if queue.ClaimCalls() != 1 {
			t.Fatalf("claim calls = %d, want 1", queue.ClaimCalls())
		}
	})

	t.Run("claim error wraps", func(t *testing.T) {
		boom := errors.New("db down")
		queue := &fakeQueue{claimErr: boom, recordResult: true}
		worker := newWorkerForTest(t, queue, &fakeDeliverer{}, &fakeTracer{}, newFakeClock(workerStart, time.Millisecond), 0, nil)
		claimed, err := worker.ProcessBatch(context.Background())
		if claimed != 0 || !errors.Is(err, boom) || !strings.Contains(err.Error(), "claim due tasks") {
			t.Fatalf("ProcessBatch = (%d, %v), want wrapped claim error", claimed, err)
		}
	})
}

func TestProcessBatchDeliversConcurrentlyAndExactlyOnce(t *testing.T) {
	const n = 10
	tasks := make([]domain.ClaimedTask, 0, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("44444444-4444-4444-8444-%012d", 100000000000+i)
		target, url := "orders-service", ordersURL
		if i%2 == 1 {
			target, url = "ledger-service", ledgerURL
		}
		tasks = append(tasks, claimedTask(id, target, url, 1, 5))
	}
	queue := newFakeQueue(tasks)
	var active, maxActive atomic.Int32
	deliverer := &fakeDeliverer{fn: func(context.Context, ports.DeliveryRequest) (ports.DeliveryResponse, error) {
		cur := active.Add(1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
		active.Add(-1)
		return ports.DeliveryResponse{StatusCode: 200}, nil
	}}
	tracer := &fakeTracer{}
	worker := newWorkerForTest(t, queue, deliverer, tracer, newFakeClock(workerStart, time.Millisecond), 0, nil)

	claimed, err := worker.ProcessBatch(context.Background())
	if err != nil || claimed != n {
		t.Fatalf("ProcessBatch = (%d, %v), want (%d, nil)", claimed, err, n)
	}
	if got := maxActive.Load(); got < 2 {
		t.Fatalf("max concurrent deliveries = %d, want concurrent batch (>1)", got)
	}
	outcomes := queue.Outcomes()
	if len(outcomes) != n {
		t.Fatalf("outcomes = %d, want %d (each task exactly once)", len(outcomes), n)
	}
	seen := map[string]int{}
	for _, o := range outcomes {
		seen[o.TaskID]++
		if o.Status != domain.StatusSucceeded {
			t.Fatalf("outcome for %s = %s, want succeeded", o.TaskID, o.Status)
		}
	}
	if len(seen) != n {
		t.Fatalf("distinct recorded tasks = %d, want %d", len(seen), n)
	}
	for id, count := range seen {
		if count != 1 {
			t.Fatalf("task %s recorded %d times, want 1", id, count)
		}
	}
	if len(tracer.Spans()) != n {
		t.Fatalf("spans = %d, want %d", len(tracer.Spans()), n)
	}
	spanIDs := map[string]bool{}
	for _, s := range tracer.Spans() {
		if s.SpanID == "" || spanIDs[s.SpanID] {
			t.Fatalf("span IDs must be unique, saw duplicate/empty %q", s.SpanID)
		}
		spanIDs[s.SpanID] = true
		if _, ok := seen[s.Tags["task.id"]]; !ok {
			t.Fatalf("span for unknown task: %v", s.Tags)
		}
	}
}

func TestProcessBatchRecoversFromPanicAndContinues(t *testing.T) {
	panicID := "55555555-5555-4555-8555-555555555551"
	okID := "55555555-5555-4555-8555-555555555552"
	batch1 := []domain.ClaimedTask{
		claimedTask(panicID, "orders-service", ordersURL, 1, 5),
		claimedTask(okID, "ledger-service", ledgerURL, 1, 5),
	}
	nextID := "55555555-5555-4555-8555-555555555553"
	queue := newFakeQueue(batch1, []domain.ClaimedTask{claimedTask(nextID, "orders-service", ordersURL, 1, 5)})
	deliverer := &fakeDeliverer{fn: func(_ context.Context, req ports.DeliveryRequest) (ports.DeliveryResponse, error) {
		if req.IdempotencyKey == panicID {
			panic("simulated bug in delivery code")
		}
		return ports.DeliveryResponse{StatusCode: 200}, nil
	}}
	tracer := &fakeTracer{}
	worker := newWorkerForTest(t, queue, deliverer, tracer, newFakeClock(workerStart, time.Millisecond), 0, nil)

	claimed, err := worker.ProcessBatch(context.Background())
	if err != nil || claimed != 2 {
		t.Fatalf("first ProcessBatch = (%d, %v), want (2, nil)", claimed, err)
	}
	outcomes := queue.Outcomes()
	if len(outcomes) != 1 || outcomes[0].TaskID != okID || outcomes[0].Status != domain.StatusSucceeded {
		t.Fatalf("after panic outcomes = %+v, want only the healthy task recorded", outcomes)
	}
	spans := tracer.Spans()
	if len(spans) != 1 || spans[0].Tags["task.id"] != okID {
		t.Fatalf("after panic spans = %+v, want only the healthy task span", spans)
	}

	if _, err := worker.ProcessBatch(context.Background()); err != nil {
		t.Fatalf("second ProcessBatch: %v", err)
	}
	outcomes = queue.Outcomes()
	if len(outcomes) != 2 || outcomes[1].TaskID != nextID {
		t.Fatalf("worker did not continue after a recovered panic: %+v", outcomes)
	}
}

func TestRunDrainsFullBatchesImmediatelyAndStopsOnCancel(t *testing.T) {
	ids := []string{
		"66666666-6666-4666-8666-666666666661",
		"66666666-6666-4666-8666-666666666662",
		"66666666-6666-4666-8666-666666666663",
		"66666666-6666-4666-8666-666666666664",
	}
	queue := newFakeQueue(
		[]domain.ClaimedTask{claimedTask(ids[0], "orders-service", ordersURL, 1, 5), claimedTask(ids[1], "ledger-service", ledgerURL, 1, 5)},
		[]domain.ClaimedTask{claimedTask(ids[2], "orders-service", ordersURL, 1, 5), claimedTask(ids[3], "ledger-service", ledgerURL, 1, 5)},
	)
	deliverer := &fakeDeliverer{}
	tracer := &fakeTracer{}
	// PollInterval is one hour: the only way to process the second batch promptly is
	// the "full batch -> loop immediately" rule in Run.
	worker := newWorkerForTest(t, queue, deliverer, tracer, newFakeClock(workerStart, time.Millisecond), 0, func(cfg *WorkerConfig) {
		cfg.BatchSize = 2
		cfg.PollInterval = time.Hour
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- worker.Run(ctx) }()

	deadline := time.Now().Add(3 * time.Second)
	for len(queue.Outcomes()) < 4 {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for 4 outcomes; got %d (full-batch drain broken)", len(queue.Outcomes()))
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return promptly after cancel")
	}
	if calls := queue.ClaimCalls(); calls < 3 {
		t.Fatalf("claim calls = %d, want at least 3 (two batches + empty poll)", calls)
	}
	outcomes := queue.Outcomes()
	gotIDs := map[string]bool{}
	for _, o := range outcomes {
		gotIDs[o.TaskID] = true
	}
	for _, id := range ids {
		if !gotIDs[id] {
			t.Fatalf("task %s was not processed", id)
		}
	}
}

func TestRunReturnsImmediatelyWhenContextAlreadyCancelled(t *testing.T) {
	queue := newFakeQueue()
	worker := newWorkerForTest(t, queue, &fakeDeliverer{}, &fakeTracer{}, newFakeClock(workerStart, time.Millisecond), 0, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := worker.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if queue.ClaimCalls() != 0 {
		t.Fatalf("claim calls = %d, want 0 after pre-cancelled context", queue.ClaimCalls())
	}
}

func TestNewDispatcherWorkerValidation(t *testing.T) {
	queue := newFakeQueue()
	deliverer := &fakeDeliverer{}
	tracer := &fakeTracer{}
	clock := newFakeClock(workerStart, time.Millisecond)
	ids := &fakeIDs{}
	jitter := fixedJitter(0)
	logger := discardLogger()
	metrics := &fakeMetrics{}
	signal := ports.NoopTaskSignal{}
	valid := WorkerConfig{
		WorkerID:                "w",
		BatchSize:               10,
		PollInterval:            time.Millisecond,
		Lease:                   30 * time.Second,
		TaskTimeout:             20 * time.Second,
		CircuitFailureThreshold: 5,
		CircuitCooldown:         10 * time.Second,
	}

	if _, err := NewDispatcherWorker(nil, deliverer, tracer, metrics, signal, clock, ids, jitter, logger, valid); err == nil {
		t.Fatal("expected error for nil queue")
	}
	if _, err := NewDispatcherWorker(queue, nil, tracer, metrics, signal, clock, ids, jitter, logger, valid); err == nil {
		t.Fatal("expected error for nil deliverer")
	}
	if _, err := NewDispatcherWorker(queue, deliverer, nil, metrics, signal, clock, ids, jitter, logger, valid); err == nil {
		t.Fatal("expected error for nil tracer")
	}
	if _, err := NewDispatcherWorker(queue, deliverer, tracer, nil, signal, clock, ids, jitter, logger, valid); err == nil {
		t.Fatal("expected error for nil metrics")
	}
	if _, err := NewDispatcherWorker(queue, deliverer, tracer, metrics, nil, clock, ids, jitter, logger, valid); err == nil {
		t.Fatal("expected error for nil signal")
	}
	if _, err := NewDispatcherWorker(queue, deliverer, tracer, metrics, signal, nil, ids, jitter, logger, valid); err == nil {
		t.Fatal("expected error for nil clock")
	}
	if _, err := NewDispatcherWorker(queue, deliverer, tracer, metrics, signal, clock, nil, jitter, logger, valid); err == nil {
		t.Fatal("expected error for nil ids")
	}
	if _, err := NewDispatcherWorker(queue, deliverer, tracer, metrics, signal, clock, ids, nil, logger, valid); err == nil {
		t.Fatal("expected error for nil jitter")
	}
	if _, err := NewDispatcherWorker(queue, deliverer, tracer, metrics, signal, clock, ids, jitter, nil, valid); err == nil {
		t.Fatal("expected error for nil logger")
	}

	badConfigs := map[string]func(*WorkerConfig){
		"empty worker id":           func(c *WorkerConfig) { c.WorkerID = "" },
		"zero batch size":           func(c *WorkerConfig) { c.BatchSize = 0 },
		"negative poll":             func(c *WorkerConfig) { c.PollInterval = -time.Second },
		"zero lease":                func(c *WorkerConfig) { c.Lease = 0 },
		"zero task timeout":         func(c *WorkerConfig) { c.TaskTimeout = 0 },
		"task timeout equals lease": func(c *WorkerConfig) { c.TaskTimeout = c.Lease },
		"task timeout above lease":  func(c *WorkerConfig) { c.TaskTimeout = c.Lease + time.Second },
		"zero circuit threshold":    func(c *WorkerConfig) { c.CircuitFailureThreshold = 0 },
		"zero circuit cooldown":     func(c *WorkerConfig) { c.CircuitCooldown = 0 },
	}
	for name, mutate := range badConfigs {
		t.Run(name, func(t *testing.T) {
			cfg := valid
			mutate(&cfg)
			if _, err := NewDispatcherWorker(queue, deliverer, tracer, metrics, signal, clock, ids, jitter, logger, cfg); err == nil {
				t.Fatalf("expected validation error for %s", name)
			}
		})
	}

	if _, err := NewDispatcherWorker(queue, deliverer, tracer, metrics, signal, clock, ids, jitter, logger, valid); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
}
