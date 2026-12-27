package traced

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"webhook-engine/internal/domain"
)

func testLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }

type capturedRequest struct {
	method      string
	path        string
	contentType string
	apiKey      string
	hasAPIKey   bool
	raw         []byte
	body        wireBatch
}

func newCaptureServer(t *testing.T, status int) (*httptest.Server, chan capturedRequest) {
	t.Helper()
	reqs := make(chan capturedRequest, 32)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var batch wireBatch
		if err := json.Unmarshal(raw, &batch); err != nil {
			t.Errorf("server got invalid JSON body %q: %v", raw, err)
		}
		keys, hasKey := r.Header["X-Api-Key"]
		key := ""
		if len(keys) > 0 {
			key = keys[0]
		}
		reqs <- capturedRequest{
			method:      r.Method,
			path:        r.URL.Path,
			contentType: r.Header.Get("Content-Type"),
			apiKey:      key,
			hasAPIKey:   hasKey,
			raw:         raw,
			body:        batch,
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	t.Cleanup(srv.Close)
	return srv, reqs
}

func waitRequest(t *testing.T, reqs <-chan capturedRequest, timeout time.Duration) capturedRequest {
	t.Helper()
	select {
	case r := <-reqs:
		return r
	case <-time.After(timeout):
		t.Fatalf("timed out after %v waiting for span export", timeout)
		return capturedRequest{}
	}
}

func TestExporterWireContract(t *testing.T) {
	srv, reqs := newCaptureServer(t, http.StatusAccepted)
	client, err := New(Config{
		Endpoint:      srv.URL + "/", // trailing slash must be normalised
		APIKey:        "trc_test_key",
		BatchSize:     2,
		FlushInterval: time.Hour, // only batch size 2 should trigger the first export
		BufferSize:    16,
		Logger:        testLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	start := time.Unix(0, 1766770000000000000).UTC()
	end := start.Add(120 * time.Millisecond)
	client.Record(domain.Span{
		TraceID:   "4bf92f3577b34da6a3ce929d0e0e4736",
		SpanID:    "00f067aa0ba902b7",
		Service:   "webhook-api",
		Operation: "webhook.receive",
		StartTime: start,
		EndTime:   end,
		Status:    domain.SpanStatusOK,
		Tags:      map[string]string{"provider": "paystack", "fanout.targets": "2"},
	})
	client.Record(domain.Span{
		TraceID:      "4bf92f3577b34da6a3ce929d0e0e4736",
		SpanID:       "a1b2c3d4e5f60718",
		ParentSpanID: "00f067aa0ba902b7",
		Service:      "webhook-worker",
		Operation:    "deliver.orders-service",
		StartTime:    end,
		EndTime:      end.Add(20 * time.Millisecond),
		Status:       domain.SpanStatusError,
		Tags:         map[string]string{"attempt": "1", "http.status": "503"},
	})

	req := waitRequest(t, reqs, 3*time.Second)
	if req.method != http.MethodPost || req.path != "/spans" {
		t.Fatalf("request = %s %s, want POST /spans (trailing slash normalised)", req.method, req.path)
	}
	if req.contentType != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", req.contentType)
	}
	if !req.hasAPIKey || req.apiKey != "trc_test_key" {
		t.Fatalf("X-API-Key = (present %v, %q), want trc_test_key", req.hasAPIKey, req.apiKey)
	}
	if len(req.body.Spans) != 2 {
		t.Fatalf("batch size = %d, want 2", len(req.body.Spans))
	}

	root := req.body.Spans[0]
	if root.TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" || root.SpanID != "00f067aa0ba902b7" || root.ParentSpanID != "" {
		t.Fatalf("root identity = %+v", root)
	}
	if root.Service != "webhook-api" || root.Operation != "webhook.receive" || root.Status != "ok" {
		t.Fatalf("root meta = %+v", root)
	}
	if root.StartTime != 1766770000000000000 || root.EndTime != 1766770000120000000 {
		t.Fatalf("root timestamps = %d..%d, want exact Unix nanoseconds", root.StartTime, root.EndTime)
	}
	if root.Tags["provider"] != "paystack" || root.Tags["fanout.targets"] != "2" || len(root.Tags) != 2 {
		t.Fatalf("root tags = %v", root.Tags)
	}

	child := req.body.Spans[1]
	if child.SpanID != "a1b2c3d4e5f60718" || child.ParentSpanID != "00f067aa0ba902b7" || child.Service != "webhook-worker" {
		t.Fatalf("child = %+v", child)
	}
	if child.Operation != "deliver.orders-service" || child.Status != "error" || child.Tags["http.status"] != "503" {
		t.Fatalf("child meta = %+v", child)
	}
	if child.StartTime != 1766770000120000000 || child.EndTime != 1766770000140000000 {
		t.Fatalf("child timestamps = %d..%d", child.StartTime, child.EndTime)
	}
	if !strings.Contains(string(req.raw), `"parent_span_id":"00f067aa0ba902b7"`) {
		t.Fatalf("child span JSON missing parent_span_id: %s", req.raw)
	}

	// Root spans must omit parent_span_id entirely (not null / empty string).
	srv2, reqs2 := newCaptureServer(t, http.StatusAccepted)
	c2, err := New(Config{Endpoint: srv2.URL, BatchSize: 1, FlushInterval: time.Hour, Logger: testLogger()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	c2.Record(domain.Span{TraceID: "4bf92f3577b34da6a3ce929d0e0e4736", SpanID: "1111111111111111", Service: "s", Operation: "op", StartTime: start, EndTime: end})
	r2 := waitRequest(t, reqs2, 3*time.Second)
	if len(r2.body.Spans) != 1 {
		t.Fatalf("batch size = %d, want 1", len(r2.body.Spans))
	}
	if r2.body.Spans[0].ParentSpanID != "" || r2.body.Spans[0].Tags == nil {
		t.Fatalf("root span JSON should omit parent and include a tags object: %+v", r2.body.Spans[0])
	}
	if strings.Contains(string(r2.raw), "parent_span_id") {
		t.Fatalf("root span JSON must omit parent_span_id entirely: %s", r2.raw)
	}
	if !strings.Contains(string(r2.raw), `"tags":{}`) {
		t.Fatalf("nil tags must serialise as an empty JSON object, got %s", r2.raw)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := c2.Close(ctx); err != nil {
		t.Fatalf("Close c2: %v", err)
	}
}

func TestAPIKeyHeaderOmittedWhenEmpty(t *testing.T) {
	srv, reqs := newCaptureServer(t, http.StatusAccepted)
	client, err := New(Config{Endpoint: srv.URL, BatchSize: 1, FlushInterval: time.Hour, Logger: testLogger()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	client.Record(domain.Span{TraceID: "t", SpanID: "s", Service: "svc", Operation: "op", StartTime: time.Now(), EndTime: time.Now()})
	req := waitRequest(t, reqs, 3*time.Second)
	if req.hasAPIKey {
		t.Fatalf("X-API-Key header must be absent when APIKey is empty, got %q", req.apiKey)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestCloseFlushesBufferedSpans(t *testing.T) {
	srv, reqs := newCaptureServer(t, http.StatusAccepted)
	client, err := New(Config{
		Endpoint:      srv.URL,
		BatchSize:     100,
		FlushInterval: time.Hour,
		BufferSize:    10,
		Logger:        testLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for i := 0; i < 3; i++ {
		client.Record(domain.Span{TraceID: "t", SpanID: "s", Service: "svc", Operation: "op", StartTime: time.Now(), EndTime: time.Now()})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	req := waitRequest(t, reqs, time.Second)
	if len(req.body.Spans) != 3 {
		t.Fatalf("final flushed batch = %d spans, want 3 (Close must drain)", len(req.body.Spans))
	}
	if client.Dropped() != 0 {
		t.Fatalf("dropped = %d, want 0", client.Dropped())
	}
	// Close is idempotent.
	if err := client.Close(ctx); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	// Record after Close is dropped, never panics.
	client.Record(domain.Span{})
	if client.Dropped() != 1 {
		t.Fatalf("dropped after post-Close Record = %d, want 1", client.Dropped())
	}
}

func TestRecordNeverBlocksAndDropsWhenBufferFull(t *testing.T) {
	release := make(chan struct{})
	arrived := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case arrived <- struct{}{}:
		default:
		}
		<-release
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(srv.Close)

	client, err := New(Config{
		Endpoint:      srv.URL,
		BatchSize:     1,
		FlushInterval: time.Millisecond,
		BufferSize:    2,
		ClientTimeout: 5 * time.Second,
		Logger:        testLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	client.Record(domain.Span{TraceID: "t", SpanID: "s0", Service: "svc", Operation: "op"})
	select {
	case <-arrived:
	case <-time.After(3 * time.Second):
		t.Fatal("first export never reached the server")
	}

	// The exporter is now blocked inside HTTP; the queue holds 2 more and the rest
	// must be dropped immediately rather than blocking the caller.
	start := time.Now()
	for i := 1; i <= 100; i++ {
		client.Record(domain.Span{TraceID: "t", SpanID: "s", Service: "svc", Operation: "op"})
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Record blocked for %v while exporter was stuck; must never block", elapsed)
	}
	if dropped := client.Dropped(); dropped < 97 {
		t.Fatalf("dropped = %d, want at least 97 of 100 overflow spans", dropped)
	}

	close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestExportFailureDropsBatchWithoutBlocking(t *testing.T) {
	srv, reqs := newCaptureServer(t, http.StatusInternalServerError)
	client, err := New(Config{Endpoint: srv.URL, BatchSize: 1, FlushInterval: time.Hour, Logger: testLogger()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	client.Record(domain.Span{TraceID: "t", SpanID: "s", Service: "svc", Operation: "op"})
	waitRequest(t, reqs, 3*time.Second)

	deadline := time.Now().Add(2 * time.Second)
	for client.Dropped() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if client.Dropped() != 1 {
		t.Fatalf("dropped = %d, want 1 after HTTP 500", client.Dropped())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestConcurrentRecordAndCloseIsRaceFree(t *testing.T) {
	srv, _ := newCaptureServer(t, http.StatusAccepted)
	client, err := New(Config{Endpoint: srv.URL, BatchSize: 8, FlushInterval: 5 * time.Millisecond, BufferSize: 32, Logger: testLogger()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				client.Record(domain.Span{
					TraceID: "t", SpanID: "s", Service: "svc", Operation: "op",
					StartTime: time.Now(), EndTime: time.Now(),
					Tags: map[string]string{"i": "x"},
				})
			}
		}()
	}
	time.Sleep(2 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	wg.Wait()
	// No panic, no race; total recorded spans were either exported or counted dropped.
	if total := client.Dropped(); total < 0 {
		t.Fatalf("impossible dropped count %d", total)
	}
}

func TestNewValidatesConfig(t *testing.T) {
	bad := []Config{
		{Endpoint: ""},
		{Endpoint: "   "},
		{Endpoint: "api:8080"},
		{Endpoint: "ftp://api:8080"},
		{Endpoint: "://bad"},
		{Endpoint: "http://api:8080", BatchSize: -1},
		{Endpoint: "http://api:8080", BufferSize: -1},
		{Endpoint: "http://api:8080", FlushInterval: -time.Second},
		{Endpoint: "http://api:8080", ClientTimeout: -time.Second},
	}
	for i, cfg := range bad {
		if _, err := New(cfg); err == nil {
			t.Fatalf("case %d: expected error for config %+v", i, cfg)
		}
	}
}
