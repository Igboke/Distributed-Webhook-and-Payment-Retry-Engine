package app

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"webhook-engine/internal/domain"
	"webhook-engine/internal/ports"
)

// ---- clock / ids / jitter / tracer ------------------------------------------------

type fakeClock struct {
	mu   sync.Mutex
	now  time.Time
	step time.Duration
}

func newFakeClock(start time.Time, step time.Duration) *fakeClock {
	return &fakeClock{now: start, step: step}
}

// Now returns the current fake time and advances it by step. Two calls therefore model
// "start" and "end" of an operation deterministically.
func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.now
	c.now = c.now.Add(c.step)
	return t
}

type fakeIDs struct {
	mu sync.Mutex
	n  int
}

func (f *fakeIDs) next() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.n++
	return f.n
}

func (f *fakeIDs) NewUUID() string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012d", f.next())
}

func (f *fakeIDs) NewTraceID() string { return fmt.Sprintf("%032x", f.next()) }

func (f *fakeIDs) NewSpanID() string { return fmt.Sprintf("%016x", f.next()) }

type fixedJitter time.Duration

func (j fixedJitter) Jitter() time.Duration { return time.Duration(j) }

type fakeTracer struct {
	mu    sync.Mutex
	spans []domain.Span
}

func (f *fakeTracer) Record(span domain.Span) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.spans = append(f.spans, span)
}

func (f *fakeTracer) Spans() []domain.Span {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]domain.Span, len(f.spans))
	copy(out, f.spans)
	return out
}

func discardLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }

// ---- ingestor ---------------------------------------------------------------------

type ingestCall struct {
	event domain.WebhookEvent
	tasks []domain.DeliveryTask
}

type fakeIngestor struct {
	mu       sync.Mutex
	calls    []ingestCall
	result   domain.IngestResult
	existing domain.WebhookEvent
	err      error
}

func (f *fakeIngestor) Ingest(_ context.Context, event domain.WebhookEvent, tasks []domain.DeliveryTask) (domain.IngestOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, ingestCall{event: event, tasks: append([]domain.DeliveryTask(nil), tasks...)})
	if f.err != nil {
		return domain.IngestOutcome{}, f.err
	}
	switch f.result {
	case domain.IngestDuplicate, domain.IngestHashConflict:
		return domain.IngestOutcome{Result: f.result, Event: f.existing}, nil
	default:
		return domain.IngestOutcome{Result: domain.IngestCreated, Event: event}, nil
	}
}

func (f *fakeIngestor) Calls() []ingestCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]ingestCall, len(f.calls))
	copy(out, f.calls)
	return out
}

// ---- queue ------------------------------------------------------------------------

type recordedAttempt struct {
	outcome domain.AttemptOutcome
}

type fakeQueue struct {
	mu           sync.Mutex
	batches      [][]domain.ClaimedTask
	claimErr     error
	claimCalls   int
	lastLimit    int
	lastLease    time.Duration
	outcomes     []recordedAttempt
	recordErr    error
	recordResult bool // zero value is false; newFakeQueue sets true
	recordHook   func(domain.AttemptOutcome) (applied bool, err error)
	onRecord     func(domain.AttemptOutcome)
}

func newFakeQueue(batches ...[]domain.ClaimedTask) *fakeQueue {
	return &fakeQueue{batches: batches, recordResult: true}
}

func (f *fakeQueue) ClaimDueTasks(_ context.Context, limit int, lease time.Duration) ([]domain.ClaimedTask, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.claimCalls++
	f.lastLimit = limit
	f.lastLease = lease
	if f.claimErr != nil {
		return nil, f.claimErr
	}
	if len(f.batches) == 0 {
		return nil, nil
	}
	batch := f.batches[0]
	f.batches = f.batches[1:]
	return batch, nil
}

func (f *fakeQueue) RecordAttempt(_ context.Context, outcome domain.AttemptOutcome) (bool, error) {
	f.mu.Lock()
	hook := f.recordHook
	onRecord := f.onRecord
	f.mu.Unlock()
	if hook != nil {
		return hook(outcome)
	}
	f.mu.Lock()
	f.outcomes = append(f.outcomes, recordedAttempt{outcome: outcome})
	applied, err := f.recordResult, f.recordErr
	f.mu.Unlock()
	if onRecord != nil {
		onRecord(outcome)
	}
	return applied, err
}

func (f *fakeQueue) Outcomes() []domain.AttemptOutcome {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]domain.AttemptOutcome, len(f.outcomes))
	for i, o := range f.outcomes {
		out[i] = o.outcome
	}
	return out
}

func (f *fakeQueue) ClaimCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.claimCalls
}

// ---- deliverer --------------------------------------------------------------------

type fakeDeliverer struct {
	mu   sync.Mutex
	reqs []ports.DeliveryRequest
	fn   func(ctx context.Context, req ports.DeliveryRequest) (ports.DeliveryResponse, error)
}

func (f *fakeDeliverer) Deliver(ctx context.Context, req ports.DeliveryRequest) (ports.DeliveryResponse, error) {
	f.mu.Lock()
	f.reqs = append(f.reqs, req)
	fn := f.fn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return ports.DeliveryResponse{StatusCode: 200, Body: `{"status":"ok"}`}, nil
}

func (f *fakeDeliverer) Requests() []ports.DeliveryRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]ports.DeliveryRequest, len(f.reqs))
	copy(out, f.reqs)
	return out
}

// ---- metrics / signal -------------------------------------------------------------

type deliveryObservation struct {
	target   string
	outcome  domain.TaskStatus
	skipped  bool
	duration time.Duration
}

type circuitObservation struct {
	target string
	state  string
}

type fakeMetrics struct {
	mu          sync.Mutex
	ingests     []domain.IngestResult
	deliveries  []deliveryObservation
	circuitLogs []circuitObservation
}

func (f *fakeMetrics) ObserveIngest(_ string, result domain.IngestResult) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ingests = append(f.ingests, result)
}

func (f *fakeMetrics) ObserveDelivery(target string, outcome domain.TaskStatus, skipped bool, duration time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deliveries = append(f.deliveries, deliveryObservation{target, outcome, skipped, duration})
}

func (f *fakeMetrics) SetCircuitState(target, state string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.circuitLogs = append(f.circuitLogs, circuitObservation{target, state})
}

func (f *fakeMetrics) Deliveries() []deliveryObservation {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]deliveryObservation(nil), f.deliveries...)
}

func (f *fakeMetrics) CircuitLogs() []circuitObservation {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]circuitObservation(nil), f.circuitLogs...)
}

type fakeSignal struct {
	mu      sync.Mutex
	wakeFn  func()
	started chan struct{}
}

func (f *fakeSignal) ListenTaskAvailable(ctx context.Context, wake func()) error {
	f.mu.Lock()
	f.wakeFn = wake
	f.mu.Unlock()
	if f.started != nil {
		select {
		case f.started <- struct{}{}:
		default:
		}
	}
	<-ctx.Done()
	return nil
}

func (f *fakeSignal) Wake() {
	f.mu.Lock()
	fn := f.wakeFn
	f.mu.Unlock()
	if fn != nil {
		fn()
	}
}

// ---- replayer / reader ------------------------------------------------------------

type fakeReplayer struct {
	task       domain.DeliveryTask
	err        error
	calls      int
	lastTaskID string
	lastVer    int
}

func (f *fakeReplayer) ReplayTask(_ context.Context, taskID string, expectedVersion int) (domain.DeliveryTask, error) {
	f.calls++
	f.lastTaskID = taskID
	f.lastVer = expectedVersion
	if f.err != nil {
		return domain.DeliveryTask{}, f.err
	}
	return f.task, nil
}

type fakeReader struct {
	events      []domain.EventWithTasks
	details     domain.EventDetails
	err         error
	lastLimit   int
	lastEventID string
	listCalls   int
	getCalls    int
}

func (f *fakeReader) ListEvents(_ context.Context, limit int) ([]domain.EventWithTasks, error) {
	f.listCalls++
	f.lastLimit = limit
	return f.events, f.err
}

func (f *fakeReader) GetEvent(_ context.Context, eventID string) (domain.EventDetails, error) {
	f.getCalls++
	f.lastEventID = eventID
	return f.details, f.err
}
