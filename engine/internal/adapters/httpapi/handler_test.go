package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"webhook-engine/internal/app"
	"webhook-engine/internal/domain"
)

// ---- fakes ------------------------------------------------------------------------

type fakeReceiver struct {
	called bool
	in     app.ReceiveInput
	res    app.ReceiveResult
	err    error
	panic  any
}

func (f *fakeReceiver) Receive(_ context.Context, in app.ReceiveInput) (app.ReceiveResult, error) {
	f.called = true
	f.in = in
	if f.panic != nil {
		panic(f.panic)
	}
	return f.res, f.err
}

type fakeReplayer struct {
	called  bool
	taskID  string
	version int
	task    domain.DeliveryTask
	err     error
}

func (f *fakeReplayer) Replay(_ context.Context, taskID string, expectedVersion int) (domain.DeliveryTask, error) {
	f.called = true
	f.taskID = taskID
	f.version = expectedVersion
	return f.task, f.err
}

type fakeInspector struct {
	events    []domain.EventWithTasks
	details   domain.EventDetails
	err       error
	lastLimit int
	lastGetID string
	listCalls int
	getCalls  int
}

func (f *fakeInspector) List(_ context.Context, limit int) ([]domain.EventWithTasks, error) {
	f.listCalls++
	f.lastLimit = limit
	return f.events, f.err
}

func (f *fakeInspector) Get(_ context.Context, eventID string) (domain.EventDetails, error) {
	f.getCalls++
	f.lastGetID = eventID
	return f.details, f.err
}

type fakeReadiness struct {
	called bool
	err    error
}

func (f *fakeReadiness) Ping(context.Context) error {
	f.called = true
	return f.err
}

func discardLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }

type testServer struct {
	handler   http.Handler
	receiver  *fakeReceiver
	replayer  *fakeReplayer
	inspector *fakeInspector
	readiness *fakeReadiness
}

func newTestServer(t *testing.T, mutate func(*Config)) *testServer {
	t.Helper()
	ts := &testServer{
		receiver:  &fakeReceiver{},
		replayer:  &fakeReplayer{},
		inspector: &fakeInspector{},
		readiness: &fakeReadiness{},
	}
	cfg := Config{}
	if mutate != nil {
		mutate(&cfg)
	}
	h, err := New(Deps{
		Receiver:  ts.receiver,
		Replayer:  ts.replayer,
		Inspector: ts.inspector,
		Readiness: ts.readiness,
		Logger:    discardLogger(),
	}, cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ts.handler = h.Routes()
	return ts
}

func (ts *testServer) do(method, path string, body string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	ts.handler.ServeHTTP(rec, req)
	return rec
}

func decodeJSON(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("response is not a JSON object: %v (body %q)", err, rec.Body.String())
	}
	return out
}

func assertJSONError(t *testing.T, rec *httptest.ResponseRecorder, wantStatus int, wantMessage string) {
	t.Helper()
	if rec.Code != wantStatus {
		t.Fatalf("status = %d, want %d (body %s)", rec.Code, wantStatus, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}
	body := decodeJSON(t, rec)
	if len(body) != 1 || body["error"] != wantMessage {
		t.Fatalf("error body = %v, want only {\"error\":%q}", body, wantMessage)
	}
}

var testTime = time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)

func sampleEvent() domain.WebhookEvent {
	return domain.WebhookEvent{
		ID:              "11111111-1111-4111-8111-111111111111",
		Provider:        domain.ProviderPaystack,
		ProviderEventID: "302961",
		EventType:       "charge.success",
		Payload:         json.RawMessage(`{"event":"charge.success","data":{"id":302961}}`),
		PayloadHash:     strings.Repeat("a", 64),
		TraceID:         strings.Repeat("b", 32),
		RootSpanID:      strings.Repeat("c", 16),
		ReceivedAt:      testTime,
	}
}

func sampleTask() domain.DeliveryTask {
	locked := testTime.Add(30 * time.Second)
	lastErr := "non-2xx response: HTTP 503"
	return domain.DeliveryTask{
		ID:            "22222222-2222-4222-8222-222222222222",
		EventID:       "11111111-1111-4111-8111-111111111111",
		TargetName:    "orders-service",
		TargetURL:     "http://orders-service:8000/fulfill-order",
		Status:        domain.StatusRetrying,
		AttemptCount:  2,
		MaxAttempts:   5,
		Version:       4,
		NextAttemptAt: testTime.Add(4 * time.Second),
		LockedUntil:   &locked,
		LastError:     &lastErr,
		UpdatedAt:     testTime.Add(time.Second),
	}
}

func sampleAttempt() domain.DeliveryAttempt {
	code := 503
	msg := "non-2xx response: HTTP 503"
	return domain.DeliveryAttempt{
		ID:            "33333333-3333-4333-8333-333333333333",
		TaskID:        "22222222-2222-4222-8222-222222222222",
		AttemptNumber: 2,
		WorkerID:      "worker-abc",
		SpanID:        strings.Repeat("d", 16),
		HTTPStatus:    &code,
		DurationMs:    123,
		ErrorMessage:  &msg,
		CreatedAt:     testTime.Add(2 * time.Second),
	}
}

// ---- webhook ingestion ------------------------------------------------------------

func TestReceivePaystackAccepted(t *testing.T) {
	ts := newTestServer(t, nil)
	ts.receiver.res = app.ReceiveResult{EventID: "evt-1", TraceID: "trace-1"}
	body := `{"event":"charge.success","data":{"id":302961}}`

	rec := ts.do(http.MethodPost, "/webhooks/paystack", body, map[string]string{
		"X-Paystack-Signature": "deadbeef",
		"X-Signature":          "must-not-be-used",
	})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202 (body %s)", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q", ct)
	}
	got := decodeJSON(t, rec)
	if len(got) != 2 || got["event_id"] != "evt-1" || got["trace_id"] != "trace-1" {
		t.Fatalf("response = %v, want only event_id and trace_id", got)
	}
	if !ts.receiver.called {
		t.Fatal("receiver was not called")
	}
	in := ts.receiver.in
	if in.Provider != "paystack" || string(in.Body) != body || in.Signature != "deadbeef" {
		t.Fatalf("receiver input = provider %q body %q signature %q", in.Provider, in.Body, in.Signature)
	}
}

func TestReceiveStripeUsesXSignatureAndNormalisesProvider(t *testing.T) {
	ts := newTestServer(t, nil)
	ts.receiver.res = app.ReceiveResult{EventID: "evt-2", TraceID: "trace-2"}

	rec := ts.do(http.MethodPost, "/webhooks/Stripe", `{"id":"evt_1","type":"charge.succeeded"}`, map[string]string{
		"X-Signature":          "stripe-sig",
		"X-Paystack-Signature": "must-not-be-used",
	})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", rec.Code)
	}
	if ts.receiver.in.Provider != "stripe" || ts.receiver.in.Signature != "stripe-sig" {
		t.Fatalf("receiver input = provider %q signature %q", ts.receiver.in.Provider, ts.receiver.in.Signature)
	}
}

func TestReceiveDuplicateReturns200ContractBody(t *testing.T) {
	ts := newTestServer(t, nil)
	ts.receiver.res = app.ReceiveResult{Duplicate: true, EventID: "evt-1", TraceID: "trace-1"}

	rec := ts.do(http.MethodPost, "/webhooks/paystack", `{}`, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	got := decodeJSON(t, rec)
	if len(got) != 3 || got["status"] != "duplicate_ignored" || got["event_id"] != "evt-1" || got["trace_id"] != "trace-1" {
		t.Fatalf("response = %v", got)
	}
}

func TestReceiveErrorMapping(t *testing.T) {
	cases := []struct {
		name    string
		err     error
		status  int
		message string
	}{
		{"unknown provider", domain.ErrUnknownProvider, 404, "unknown provider"},
		{"invalid signature", domain.ErrInvalidSignature, 401, "invalid signature"},
		{"wrapped invalid signature", fmt.Errorf("ctx: %w", domain.ErrInvalidSignature), 401, "invalid signature"},
		{"invalid payload", domain.ErrInvalidPayload, 400, "invalid payload"},
		{"wrapped invalid payload", fmt.Errorf("%w: missing id", domain.ErrInvalidPayload), 400, "invalid payload"},
		{"hash conflict", domain.ErrHashConflict, 422, "idempotency key reused with different payload"},
		{"wrapped hash conflict", fmt.Errorf("ingest: %w", domain.ErrHashConflict), 422, "idempotency key reused with different payload"},
		{"internal", errors.New("connection reset by peer"), 500, "internal server error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ts := newTestServer(t, nil)
			ts.receiver.err = tc.err
			rec := ts.do(http.MethodPost, "/webhooks/paystack", `{}`, nil)
			assertJSONError(t, rec, tc.status, tc.message)
		})
	}
}

func TestReceiveBodyTooLarge(t *testing.T) {
	ts := newTestServer(t, func(c *Config) { c.MaxBodyBytes = 16 })
	rec := ts.do(http.MethodPost, "/webhooks/paystack", strings.Repeat("x", 64), nil)
	assertJSONError(t, rec, http.StatusRequestEntityTooLarge, "request body too large")
	if ts.receiver.called {
		t.Fatal("receiver must not be called when the body is too large")
	}
}

// ---- health / readiness -----------------------------------------------------------

func TestHealthAndReady(t *testing.T) {
	ts := newTestServer(t, nil)

	rec := ts.do(http.MethodGet, "/health", "", nil)
	if rec.Code != 200 {
		t.Fatalf("health status = %d", rec.Code)
	}
	if got := decodeJSON(t, rec); len(got) != 1 || got["status"] != "ok" {
		t.Fatalf("health body = %v", got)
	}

	rec = ts.do(http.MethodGet, "/ready", "", nil)
	if rec.Code != 200 {
		t.Fatalf("ready status = %d, want 200 (db ping ok)", rec.Code)
	}
	if got := decodeJSON(t, rec); len(got) != 1 || got["status"] != "ready" {
		t.Fatalf("ready body = %v", got)
	}
	if !ts.readiness.called {
		t.Fatal("readiness checker was not called")
	}

	ts.readiness.err = errors.New("dial tcp: connection refused")
	rec = ts.do(http.MethodGet, "/ready", "", nil)
	assertJSONError(t, rec, http.StatusServiceUnavailable, "not ready")
}

// ---- inspection -------------------------------------------------------------------

func TestListEventsContractAndLimit(t *testing.T) {
	ts := newTestServer(t, nil)
	ts.inspector.events = []domain.EventWithTasks{{Event: sampleEvent(), Tasks: []domain.DeliveryTask{sampleTask()}}}

	rec := ts.do(http.MethodGet, "/api/events", "", nil)
	if rec.Code != 200 {
		t.Fatalf("status = %d (body %s)", rec.Code, rec.Body.String())
	}
	if ts.inspector.lastLimit != 0 {
		t.Fatalf("service limit = %d, want 0 (service applies default 20)", ts.inspector.lastLimit)
	}
	var payload struct {
		Events []map[string]any `json:"events"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(payload.Events) != 1 {
		t.Fatalf("events len = %d, want 1", len(payload.Events))
	}
	ev := payload.Events[0]
	for _, field := range []string{"id", "provider", "provider_event_id", "event_type", "payload", "payload_hash", "trace_id", "root_span_id", "received_at", "delivery_tasks"} {
		if _, ok := ev[field]; !ok {
			t.Fatalf("event object missing field %q: %v", field, ev)
		}
	}
	tasks, ok := ev["delivery_tasks"].([]any)
	if !ok || len(tasks) != 1 {
		t.Fatalf("delivery_tasks = %v", ev["delivery_tasks"])
	}
	task := tasks[0].(map[string]any)
	if task["version"] != float64(4) || task["status"] != "retrying" || task["attempt_count"] != float64(2) || task["max_attempts"] != float64(5) {
		t.Fatalf("task fields = %v", task)
	}

	rec = ts.do(http.MethodGet, "/api/events?limit=5", "", nil)
	if rec.Code != 200 || ts.inspector.lastLimit != 5 {
		t.Fatalf("limit=5: status %d, service limit %d", rec.Code, ts.inspector.lastLimit)
	}
	for _, bad := range []string{"abc", "-1", "1.5"} {
		rec = ts.do(http.MethodGet, "/api/events?limit="+bad, "", nil)
		assertJSONError(t, rec, http.StatusBadRequest, "invalid limit")
	}
}

func TestListEventsEmptyAndNilSlicesSerializeAsArrays(t *testing.T) {
	ts := newTestServer(t, nil)
	ts.inspector.events = nil
	rec := ts.do(http.MethodGet, "/api/events", "", nil)
	if rec.Code != 200 {
		t.Fatalf("status = %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"events":[]`) {
		t.Fatalf("empty list must be JSON array, got %s", rec.Body.String())
	}

	ts.inspector.details = domain.EventDetails{Event: sampleEvent(), Tasks: nil, Attempts: nil}
	rec = ts.do(http.MethodGet, "/api/events/11111111-1111-4111-8111-111111111111", "", nil)
	if rec.Code != 200 {
		t.Fatalf("get status = %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{`"delivery_tasks":[]`, `"delivery_attempts":[]`} {
		if !strings.Contains(body, want) {
			t.Fatalf("body missing %s: %s", want, body)
		}
	}
}

func TestGetEventContract(t *testing.T) {
	ts := newTestServer(t, nil)
	ts.inspector.details = domain.EventDetails{
		Event:    sampleEvent(),
		Tasks:    []domain.DeliveryTask{sampleTask()},
		Attempts: []domain.DeliveryAttempt{sampleAttempt()},
	}

	rec := ts.do(http.MethodGet, "/api/events/11111111-1111-4111-8111-111111111111", "", nil)
	if rec.Code != 200 {
		t.Fatalf("status = %d (body %s)", rec.Code, rec.Body.String())
	}
	if ts.inspector.lastGetID != "11111111-1111-4111-8111-111111111111" {
		t.Fatalf("inspector id = %q", ts.inspector.lastGetID)
	}
	var payload struct {
		Event            map[string]any   `json:"event"`
		DeliveryTasks    []map[string]any `json:"delivery_tasks"`
		DeliveryAttempts []map[string]any `json:"delivery_attempts"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if payload.Event["id"] != "11111111-1111-4111-8111-111111111111" || len(payload.DeliveryTasks) != 1 || len(payload.DeliveryAttempts) != 1 {
		t.Fatalf("payload = %+v", payload)
	}
	att := payload.DeliveryAttempts[0]
	for _, field := range []string{"id", "task_id", "attempt_number", "worker_id", "span_id", "http_status", "duration_ms", "error_message", "created_at"} {
		if _, ok := att[field]; !ok {
			t.Fatalf("attempt missing field %q: %v", field, att)
		}
	}
	if att["worker_id"] != "worker-abc" || att["http_status"] != float64(503) || att["duration_ms"] != float64(123) {
		t.Fatalf("attempt fields = %v", att)
	}
	// Nullable fields must be present as explicit JSON null, never omitted.
	task := payload.DeliveryTasks[0]
	if _, ok := task["locked_until"]; !ok {
		t.Fatalf("task missing locked_until: %v", task)
	}
	if _, ok := task["last_error"]; !ok {
		t.Fatalf("task missing last_error: %v", task)
	}
}

func TestGetEventErrors(t *testing.T) {
	cases := []struct {
		err     error
		status  int
		message string
	}{
		{domain.ErrInvalidID, 400, "invalid id"},
		{domain.ErrEventNotFound, 404, "event not found"},
		{errors.New("db down"), 500, "internal server error"},
	}
	for _, tc := range cases {
		ts := newTestServer(t, nil)
		ts.inspector.err = tc.err
		rec := ts.do(http.MethodGet, "/api/events/not-a-uuid", "", nil)
		assertJSONError(t, rec, tc.status, tc.message)
	}
}

// ---- replay -----------------------------------------------------------------------

func TestReplaySuccessContract(t *testing.T) {
	ts := newTestServer(t, nil)
	task := sampleTask()
	task.Status = domain.StatusPending
	task.AttemptCount = 0
	task.Version = 5
	task.LockedUntil = nil
	task.LastError = nil
	ts.replayer.task = task

	rec := ts.do(http.MethodPost, "/api/tasks/22222222-2222-4222-8222-222222222222/replay", `{"version":4}`, nil)
	if rec.Code != 200 {
		t.Fatalf("status = %d (body %s)", rec.Code, rec.Body.String())
	}
	if !ts.replayer.called || ts.replayer.taskID != task.ID || ts.replayer.version != 4 {
		t.Fatalf("replayer call = (called %v id %q version %d)", ts.replayer.called, ts.replayer.taskID, ts.replayer.version)
	}
	var payload struct {
		Task map[string]any `json:"task"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(payload.Task) == 0 || payload.Task["id"] != task.ID || payload.Task["status"] != "pending" || payload.Task["version"] != float64(5) || payload.Task["attempt_count"] != float64(0) {
		t.Fatalf("task = %v", payload.Task)
	}
	if payload.Task["locked_until"] != nil || payload.Task["last_error"] != nil {
		t.Fatalf("replayed task should null locked_until/last_error: %v", payload.Task)
	}
}

func TestReplayErrors(t *testing.T) {
	cases := []struct {
		name    string
		err     error
		status  int
		message string
	}{
		{"version conflict", domain.ErrVersionConflict, 409, "version conflict"},
		{"task not found", domain.ErrTaskNotFound, 404, "task not found"},
		{"invalid id", domain.ErrInvalidID, 400, "invalid id"},
		{"invalid version", domain.ErrInvalidVersion, 400, "invalid version"},
		{"internal", errors.New("db down"), 500, "internal server error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ts := newTestServer(t, nil)
			ts.replayer.err = tc.err
			rec := ts.do(http.MethodPost, "/api/tasks/22222222-2222-4222-8222-222222222222/replay", `{"version":4}`, nil)
			assertJSONError(t, rec, tc.status, tc.message)
		})
	}
}

func TestReplayMalformedBodies(t *testing.T) {
	badBodies := []string{
		``,
		`not json`,
		`{"version":"four"}`,
		`{"version":4} garbage`,
		`{"version":4}{"version":5}`,
		`[]`,
	}
	for _, body := range badBodies {
		ts := newTestServer(t, nil)
		rec := ts.do(http.MethodPost, "/api/tasks/22222222-2222-4222-8222-222222222222/replay", body, nil)
		assertJSONError(t, rec, http.StatusBadRequest, "invalid json body")
		if ts.replayer.called {
			t.Fatalf("body %q must be rejected before calling the replayer", body)
		}
	}

	// Missing version decodes as 0 and is passed to the service (which rejects it).
	ts := newTestServer(t, nil)
	ts.replayer.err = domain.ErrInvalidVersion
	rec := ts.do(http.MethodPost, "/api/tasks/22222222-2222-4222-8222-222222222222/replay", `{}`, nil)
	assertJSONError(t, rec, http.StatusBadRequest, "invalid version")
	if !ts.replayer.called || ts.replayer.version != 0 {
		t.Fatalf("replayer call = (called %v version %d), want version 0", ts.replayer.called, ts.replayer.version)
	}
}

// ---- routing, middleware, headers -------------------------------------------------

func TestRoutingFallbacksAreJSON(t *testing.T) {
	ts := newTestServer(t, nil)

	cases := []struct {
		method  string
		path    string
		status  int
		message string
	}{
		{http.MethodGet, "/webhooks/paystack", 405, "method not allowed"},
		{http.MethodPut, "/webhooks/stripe", 405, "method not allowed"},
		{http.MethodPost, "/health", 405, "method not allowed"},
		{http.MethodDelete, "/api/events", 405, "method not allowed"},
		{http.MethodPost, "/api/events", 405, "method not allowed"},
		{http.MethodPost, "/api/events/11111111-1111-4111-8111-111111111111", 405, "method not allowed"},
		{http.MethodGet, "/api/tasks/22222222-2222-4222-8222-222222222222/replay", 405, "method not allowed"},
		{http.MethodGet, "/nope", 404, "not found"},
		{http.MethodPost, "/nope", 404, "not found"},
		{http.MethodGet, "/api/unknown", 404, "not found"},
	}
	for _, tc := range cases {
		rec := ts.do(tc.method, tc.path, "", nil)
		assertJSONError(t, rec, tc.status, tc.message)
	}
}

func TestSecurityHeadersPresentOnEveryResponse(t *testing.T) {
	ts := newTestServer(t, nil)
	for _, path := range []string{"/health", "/nope"} {
		rec := ts.do(http.MethodGet, path, "", nil)
		hdr := rec.Header()
		if hdr.Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("%s: X-Content-Type-Options = %q", path, hdr.Get("X-Content-Type-Options"))
		}
		if hdr.Get("X-Frame-Options") != "DENY" {
			t.Fatalf("%s: X-Frame-Options = %q", path, hdr.Get("X-Frame-Options"))
		}
		if hdr.Get("Referrer-Policy") != "no-referrer" {
			t.Fatalf("%s: Referrer-Policy = %q", path, hdr.Get("Referrer-Policy"))
		}
		if hdr.Get("Cache-Control") != "no-store" {
			t.Fatalf("%s: Cache-Control = %q", path, hdr.Get("Cache-Control"))
		}
	}
}

func TestPanicRecoveryReturnsJSON500(t *testing.T) {
	ts := newTestServer(t, nil)
	ts.receiver.panic = "boom"

	rec := ts.do(http.MethodPost, "/webhooks/paystack", `{}`, nil)
	assertJSONError(t, rec, http.StatusInternalServerError, "internal server error")

	// The server keeps working after a recovered panic.
	ts.receiver.panic = nil
	ts.receiver.res = app.ReceiveResult{EventID: "evt", TraceID: "trace"}
	rec = ts.do(http.MethodPost, "/webhooks/paystack", `{}`, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("post-panic request status = %d, want 202", rec.Code)
	}
	if rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatal("security headers missing after recovered panic")
	}
}

func TestRequestLoggingCapturesStatusAndPath(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	h, err := New(Deps{
		Receiver:  &fakeReceiver{res: app.ReceiveResult{EventID: "e", TraceID: "t"}},
		Replayer:  &fakeReplayer{},
		Inspector: &fakeInspector{},
		Readiness: &fakeReadiness{},
		Logger:    logger,
	}, Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/webhooks/paystack", strings.NewReader(`{}`))
	req.Header.Set("X-Paystack-Signature", "sig")
	rec := httptest.NewRecorder()
	h.Routes().ServeHTTP(rec, req)

	var entry map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &entry); err != nil {
		t.Fatalf("log is not one JSON object: %v (%q)", err, buf.String())
	}
	if entry["msg"] != "http request" || entry["method"] != "POST" || entry["path"] != "/webhooks/paystack" || entry["status"] != float64(202) {
		t.Fatalf("log entry = %v", entry)
	}
	if _, ok := entry["duration_ms"]; !ok {
		t.Fatalf("log entry missing duration_ms: %v", entry)
	}
}

type recordingHTTPMetrics struct {
	method, route string
	status        int
	calls         int
}

func (r *recordingHTTPMetrics) ObserveHTTPRequest(method, route string, status int, _ time.Duration) {
	r.method, r.route, r.status = method, route, status
	r.calls++
}

func TestOpenAPISpecIsServedFromEmbeddedContract(t *testing.T) {
	ts := newTestServer(t, nil)
	rec := ts.do(http.MethodGet, "/openapi.yaml", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, "application/yaml") {
		t.Fatalf("Content-Type = %q, want application/yaml", got)
	}
	body := rec.Body.String()
	for _, want := range []string{"openapi: 3.0.3", "/webhooks/{provider}:", "/api/tasks/{task_id}/replay:", "version conflict"} {
		if !strings.Contains(body, want) {
			t.Fatalf("OpenAPI document missing %q", want)
		}
	}
	if rec := ts.do(http.MethodPost, "/openapi.yaml", "", nil); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /openapi.yaml status = %d, want 405", rec.Code)
	}
}

func TestHTTPMetricsRecordRoutePatternAndStatus(t *testing.T) {
	metrics := &recordingHTTPMetrics{}
	h, err := New(Deps{
		Receiver:  &fakeReceiver{res: app.ReceiveResult{EventID: "e", TraceID: "t"}},
		Replayer:  &fakeReplayer{},
		Inspector: &fakeInspector{},
		Readiness: &fakeReadiness{},
		Metrics:   metrics,
		Logger:    discardLogger(),
	}, Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/webhooks/paystack", strings.NewReader(`{}`))
	req.Header.Set("X-Paystack-Signature", "sig")
	rec := httptest.NewRecorder()
	h.Routes().ServeHTTP(rec, req)
	if metrics.calls != 1 || metrics.method != http.MethodPost || metrics.status != http.StatusAccepted || metrics.route != "POST /webhooks/{provider}" {
		t.Fatalf("metrics observation = %+v, want pattern POST /webhooks/{provider}", metrics)
	}

	// Unknown paths are bucketed under a bounded label instead of the raw path.
	rec = httptest.NewRecorder()
	h.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/nope/"+strings.Repeat("x", 200), nil))
	if metrics.calls != 2 || metrics.route != "unmatched" || metrics.status != http.StatusNotFound {
		t.Fatalf("unmatched metrics observation = %+v", metrics)
	}
}

func TestNewValidation(t *testing.T) {
	valid := Deps{
		Receiver:  &fakeReceiver{},
		Replayer:  &fakeReplayer{},
		Inspector: &fakeInspector{},
		Readiness: &fakeReadiness{},
		Logger:    discardLogger(),
	}
	mutations := map[string]func(*Deps){
		"nil receiver":  func(d *Deps) { d.Receiver = nil },
		"nil replayer":  func(d *Deps) { d.Replayer = nil },
		"nil inspector": func(d *Deps) { d.Inspector = nil },
		"nil readiness": func(d *Deps) { d.Readiness = nil },
		"nil logger":    func(d *Deps) { d.Logger = nil },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			deps := valid
			mutate(&deps)
			if _, err := New(deps, Config{}); err == nil {
				t.Fatalf("expected error for %s", name)
			}
		})
	}
	if _, err := New(valid, Config{}); err != nil {
		t.Fatalf("valid deps rejected: %v", err)
	}
}
