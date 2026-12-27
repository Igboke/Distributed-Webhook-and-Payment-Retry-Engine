package app

import (
	"context"
	"strings"
	"testing"
	"time"

	"webhook-engine/internal/domain"
	"webhook-engine/internal/ports"
)

func newWorkerWithDeps(
	t *testing.T,
	queue *fakeQueue,
	deliverer *fakeDeliverer,
	metrics *fakeMetrics,
	signal ports.TaskSignal,
	clock *fakeClock,
	mutate func(*WorkerConfig),
) *DispatcherWorker {
	t.Helper()
	cfg := WorkerConfig{
		WorkerID:                "worker-test",
		BatchSize:               10,
		PollInterval:            time.Millisecond,
		Lease:                   30 * time.Second,
		TaskTimeout:             20 * time.Second,
		CircuitFailureThreshold: 2,
		CircuitCooldown:         10 * time.Second,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	if signal == nil {
		signal = ports.NoopTaskSignal{}
	}
	if metrics == nil {
		metrics = &fakeMetrics{}
	}
	worker, err := NewDispatcherWorker(queue, deliverer, &fakeTracer{}, metrics, signal, clock, &fakeIDs{}, fixedJitter(0), discardLogger(), cfg)
	if err != nil {
		t.Fatalf("NewDispatcherWorker: %v", err)
	}
	return worker
}

func TestDeliverPermanent4xxDeadLettersImmediately(t *testing.T) {
	task := claimedTask(ordersTaskID, "orders-service", ordersURL, 1, 5)
	queue := newFakeQueue([]domain.ClaimedTask{task})
	deliverer := &fakeDeliverer{fn: func(context.Context, ports.DeliveryRequest) (ports.DeliveryResponse, error) {
		return ports.DeliveryResponse{StatusCode: 422, Body: `{"error":"unprocessable"}`}, nil
	}}
	metrics := &fakeMetrics{}
	worker := newWorkerWithDeps(t, queue, deliverer, metrics, nil, newFakeClock(workerStart, 100*time.Millisecond), nil)

	if _, err := worker.ProcessBatch(context.Background()); err != nil {
		t.Fatalf("ProcessBatch: %v", err)
	}
	out := queue.Outcomes()[0]
	if out.Status != domain.StatusDeadLetter {
		t.Fatalf("status = %s, want dead_letter for permanent 422", out.Status)
	}
	if !out.NextAttemptAt.IsZero() {
		t.Fatalf("permanent failure must not schedule a retry, got %v", out.NextAttemptAt)
	}
	if out.HTTPStatus == nil || *out.HTTPStatus != 422 {
		t.Fatalf("http status = %v, want 422", out.HTTPStatus)
	}
	span := worker.tracer.(*fakeTracer).Spans()[0]
	if span.Status != domain.SpanStatusError || span.Tags["failure.class"] != "permanent" || span.Tags["task.outcome"] != "dead_letter" {
		t.Fatalf("permanent failure span = %+v", span)
	}
	obs := metrics.Deliveries()
	if len(obs) != 1 || obs[0].outcome != domain.StatusDeadLetter || obs[0].skipped {
		t.Fatalf("metrics = %+v", obs)
	}
}

func TestDeliverHonorsRetryAfterWithCap(t *testing.T) {
	tests := []struct {
		name       string
		retryAfter time.Duration
		want       time.Duration
	}{
		{"honors hint", 7 * time.Second, 7 * time.Second},
		{"caps excessive hint", time.Hour, domain.MaxRetryAfter},
		{"zero uses exponential backoff", 0, 2 * time.Second},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			task := claimedTask(ordersTaskID, "orders-service", ordersURL, 1, 5)
			queue := newFakeQueue([]domain.ClaimedTask{task})
			deliverer := &fakeDeliverer{fn: func(context.Context, ports.DeliveryRequest) (ports.DeliveryResponse, error) {
				return ports.DeliveryResponse{StatusCode: 429, Body: "slow down", RetryAfter: tc.retryAfter}, nil
			}}
			worker := newWorkerWithDeps(t, queue, deliverer, nil, nil, newFakeClock(workerStart, 100*time.Millisecond), nil)
			if _, err := worker.ProcessBatch(context.Background()); err != nil {
				t.Fatalf("ProcessBatch: %v", err)
			}
			out := queue.Outcomes()[0]
			if out.Status != domain.StatusRetrying {
				t.Fatalf("status = %s, want retrying", out.Status)
			}
			if want := workerStart.Add(100*time.Millisecond + tc.want); !out.NextAttemptAt.Equal(want) {
				t.Fatalf("next_attempt_at = %v, want %v", out.NextAttemptAt, want)
			}
			if got := worker.tracer.(*fakeTracer).Spans()[0].Tags["retry.after_ms"]; tc.name == "honors hint" && got != "7000" {
				t.Fatalf("retry.after_ms = %q, want 7000", got)
			}
		})
	}
}

func TestCircuitBreakerStateMachine(t *testing.T) {
	metrics := &fakeMetrics{}
	breaker := newCircuitBreaker(2, 10*time.Second, metrics)
	t0 := workerStart

	if allowed, _ := breaker.allow("orders-service", t0); !allowed {
		t.Fatal("closed breaker must allow")
	}
	breaker.record("orders-service", t0, false, true)
	if got := breaker.state("orders-service", t0); got != CircuitClosed {
		t.Fatalf("after 1 failure state = %s, want closed", got)
	}
	breaker.record("orders-service", t0.Add(time.Second), false, true)
	openUntil := t0.Add(11 * time.Second)
	if got := breaker.state("orders-service", t0.Add(2*time.Second)); got != CircuitOpen {
		t.Fatalf("after threshold state = %s, want open", got)
	}
	allowed, retryAt := breaker.allow("orders-service", t0.Add(2*time.Second))
	if allowed || !retryAt.Equal(openUntil) {
		t.Fatalf("open allow = (%v, %v), want (false, %v)", allowed, retryAt, openUntil)
	}
	// Cooldown elapsed: one half-open probe is allowed, concurrent callers are deferred.
	if allowed, _ := breaker.allow("orders-service", openUntil); !allowed {
		t.Fatal("half-open probe must be allowed after cooldown")
	}
	if allowed, retryAt := breaker.allow("orders-service", openUntil); allowed || retryAt.Before(openUntil) {
		t.Fatalf("second half-open caller = (%v, %v), want deferred", allowed, retryAt)
	}
	// Failed probe reopens immediately.
	breaker.record("orders-service", openUntil, false, true)
	if got := breaker.state("orders-service", openUntil.Add(time.Second)); got != CircuitOpen {
		t.Fatalf("failed probe state = %s, want open", got)
	}
	// Next probe succeeds -> closed and failures reset.
	probeAt := openUntil.Add(11 * time.Second)
	if allowed, _ := breaker.allow("orders-service", probeAt); !allowed {
		t.Fatal("probe after second cooldown must be allowed")
	}
	breaker.record("orders-service", probeAt, true, false)
	if got := breaker.state("orders-service", probeAt); got != CircuitClosed {
		t.Fatalf("successful probe state = %s, want closed", got)
	}
	if allowed, _ := breaker.allow("orders-service", probeAt); !allowed {
		t.Fatal("closed breaker should allow after successful probe")
	}
	// A permanent failure closes a half-open breaker because the target is reachable.
	breaker.record("orders-service", probeAt, false, true)
	breaker.record("orders-service", probeAt, false, true)
	breaker.record("orders-service", probeAt, false, true)
	if got := breaker.state("orders-service", probeAt); got != CircuitOpen {
		t.Fatalf("expected open before permanent close test, got %s", got)
	}
	probeAt2 := probeAt.Add(11 * time.Second)
	breaker.allow("orders-service", probeAt2)
	breaker.record("orders-service", probeAt2, false, false)
	if got := breaker.state("orders-service", probeAt2); got != CircuitClosed {
		t.Fatalf("permanent rejection should close breaker, got %s", got)
	}
	states := []string{}
	for _, log := range metrics.CircuitLogs() {
		states = append(states, log.state)
	}
	joined := strings.Join(states, ",")
	for _, want := range []string{CircuitOpen, CircuitHalfOpen, CircuitClosed} {
		if !strings.Contains(joined, want) {
			t.Fatalf("circuit metric states = %v, missing %q", states, want)
		}
	}
}

func TestCircuitBreakerDefersWithoutConsumingAttempt(t *testing.T) {
	task1 := claimedTask(ordersTaskID, "orders-service", ordersURL, 1, 5)
	task2 := claimedTask("11111111-1111-4111-8111-111111111112", "orders-service", ordersURL, 1, 5)
	task3 := claimedTask("11111111-1111-4111-8111-111111111113", "orders-service", ordersURL, 1, 5)
	queue := newFakeQueue([]domain.ClaimedTask{task1}, []domain.ClaimedTask{task2}, []domain.ClaimedTask{task3})
	deliverer := &fakeDeliverer{fn: func(context.Context, ports.DeliveryRequest) (ports.DeliveryResponse, error) {
		return ports.DeliveryResponse{StatusCode: 503, Body: "down"}, nil
	}}
	metrics := &fakeMetrics{}
	clock := newFakeClock(workerStart, 100*time.Millisecond)
	worker := newWorkerWithDeps(t, queue, deliverer, metrics, nil, clock, func(c *WorkerConfig) {
		c.CircuitFailureThreshold = 2
		c.CircuitCooldown = 10 * time.Second
	})

	for i := 0; i < 2; i++ {
		if _, err := worker.ProcessBatch(context.Background()); err != nil {
			t.Fatalf("ProcessBatch %d: %v", i, err)
		}
	}
	if got := worker.circuits.state("orders-service", workerStart.Add(200*time.Millisecond)); got != CircuitOpen {
		t.Fatalf("breaker state = %s, want open", got)
	}

	// Third task is claimed while the breaker is open: no HTTP call and no span, and the
	// outcome is marked Skipped so the store can decrement attempt_count.
	claimed, err := worker.ProcessBatch(context.Background())
	if err != nil || claimed != 1 {
		t.Fatalf("ProcessBatch deferred = (%d, %v), want (1, nil)", claimed, err)
	}
	outcomes := queue.Outcomes()
	if len(outcomes) != 3 {
		t.Fatalf("outcomes = %d, want 3", len(outcomes))
	}
	deferred := outcomes[2]
	if !deferred.Skipped || deferred.Status != domain.StatusRetrying || deferred.TaskID != task3.Task.ID {
		t.Fatalf("deferred outcome = %+v", deferred)
	}
	if deferred.ErrorMessage == "" || deferred.NextAttemptAt.IsZero() {
		t.Fatalf("deferred outcome missing error/retry time: %+v", deferred)
	}
	if len(deliverer.Requests()) != 2 {
		t.Fatalf("HTTP calls = %d, want 2 (deferred task must not touch target)", len(deliverer.Requests()))
	}
	if spans := worker.tracer.(*fakeTracer).Spans(); len(spans) != 2 {
		t.Fatalf("spans = %d, want 2 (no span for skipped attempt)", len(spans))
	}
	deliveries := metrics.Deliveries()
	if len(deliveries) != 3 || !deliveries[2].skipped || deliveries[2].outcome != domain.StatusRetrying {
		t.Fatalf("delivery metrics = %+v", deliveries)
	}

	// After cooldown, a half-open probe succeeds and closes the breaker.
	clock.mu.Lock()
	clock.now = deferred.NextAttemptAt.Add(time.Second)
	clock.mu.Unlock()
	queue.batches = append(queue.batches, []domain.ClaimedTask{
		claimedTask("11111111-1111-4111-8111-111111111114", "orders-service", ordersURL, 1, 5),
	})
	deliverer.fn = func(context.Context, ports.DeliveryRequest) (ports.DeliveryResponse, error) {
		return ports.DeliveryResponse{StatusCode: 200}, nil
	}
	if _, err := worker.ProcessBatch(context.Background()); err != nil {
		t.Fatalf("probe ProcessBatch: %v", err)
	}
	clock.mu.Lock()
	probeStateAt := clock.now
	clock.mu.Unlock()
	if got := worker.circuits.state("orders-service", probeStateAt); got != CircuitClosed {
		t.Fatalf("breaker after successful probe = %s, want closed", got)
	}
	probeOut := queue.Outcomes()[3]
	if probeOut.Status != domain.StatusSucceeded || probeOut.Skipped {
		t.Fatalf("probe outcome = %+v, want succeeded", probeOut)
	}
}

func TestRunWakesImmediatelyOnTaskSignal(t *testing.T) {
	task := claimedTask(ordersTaskID, "orders-service", ordersURL, 1, 5)
	queue := newFakeQueue(nil, []domain.ClaimedTask{task})
	signal := &fakeSignal{started: make(chan struct{}, 1)}
	worker := newWorkerWithDeps(t, queue, &fakeDeliverer{}, &fakeMetrics{}, signal, newFakeClock(workerStart, time.Millisecond), func(c *WorkerConfig) {
		c.BatchSize = 1
		c.PollInterval = time.Hour // only a signal wakeup can finish this promptly
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- worker.Run(ctx) }()

	select {
	case <-signal.started:
	case <-time.After(2 * time.Second):
		t.Fatal("signal listener did not start")
	}
	// First poll found an empty queue and would sleep for an hour; wake it.
	signal.Wake()

	deadline := time.Now().Add(2 * time.Second)
	for len(queue.Outcomes()) < 1 {
		if time.Now().After(deadline) {
			t.Fatal("worker did not process task after signal wakeup (poll fallback only?)")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after cancel")
	}
	if out := queue.Outcomes()[0]; out.TaskID != task.Task.ID || out.Status != domain.StatusSucceeded {
		t.Fatalf("outcome = %+v", out)
	}
}
