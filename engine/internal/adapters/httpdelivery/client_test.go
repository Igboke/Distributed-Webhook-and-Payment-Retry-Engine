package httpdelivery

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"webhook-engine/internal/ports"
)

func TestDeliverSendsContractHeadersAndPayload(t *testing.T) {
	type captured struct {
		method, path, contentType, traceID, parentSpanID, traceparent, idempotencyKey, eventID, eventType, provider string
		body                                                                                                        string
	}
	got := make(chan captured, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		got <- captured{
			method:         r.Method,
			path:           r.URL.Path,
			contentType:    r.Header.Get("Content-Type"),
			traceID:        r.Header.Get("X-Trace-Id"),
			parentSpanID:   r.Header.Get("X-Parent-Span-Id"),
			traceparent:    r.Header.Get("Traceparent"),
			idempotencyKey: r.Header.Get("X-Idempotency-Key"),
			eventID:        r.Header.Get("X-Event-Id"),
			eventType:      r.Header.Get("X-Event-Type"),
			provider:       r.Header.Get("X-Provider"),
			body:           string(raw),
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"fulfilled"}`))
	}))
	defer srv.Close()

	client, err := New(2 * time.Second)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	payload := []byte(`{"event":"charge.success","data":{"id":302961}}`)
	resp, err := client.Deliver(context.Background(), ports.DeliveryRequest{
		URL:            srv.URL + "/fulfill-order",
		Payload:        payload,
		TargetName:     "orders-service",
		EventID:        "22222222-2222-4222-8222-222222222222",
		EventType:      "charge.success",
		Provider:       "paystack",
		TraceID:        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		ParentSpanID:   "0000000000000001",
		IdempotencyKey: "11111111-1111-4111-8111-111111111111",
	})
	if err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	if resp.StatusCode != 200 || resp.Body != `{"status":"fulfilled"}` {
		t.Fatalf("response = %+v", resp)
	}

	c := <-got
	if c.method != http.MethodPost || c.path != "/fulfill-order" {
		t.Fatalf("request line = %s %s", c.method, c.path)
	}
	if c.contentType != "application/json" {
		t.Fatalf("Content-Type = %q", c.contentType)
	}
	if c.traceID != "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" {
		t.Fatalf("X-Trace-Id = %q", c.traceID)
	}
	if c.parentSpanID != "0000000000000001" {
		t.Fatalf("X-Parent-Span-Id = %q", c.parentSpanID)
	}
	if want := "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-0000000000000001-01"; c.traceparent != want {
		t.Fatalf("Traceparent = %q, want %q", c.traceparent, want)
	}
	if c.idempotencyKey != "11111111-1111-4111-8111-111111111111" {
		t.Fatalf("X-Idempotency-Key = %q", c.idempotencyKey)
	}
	if c.eventID != "22222222-2222-4222-8222-222222222222" || c.eventType != "charge.success" || c.provider != "paystack" {
		t.Fatalf("context headers = %+v", c)
	}
	if c.body != string(payload) {
		t.Fatalf("body = %q, want %q", c.body, payload)
	}
}

func TestDeliverNon2xxIsReturnedNotErrored(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "chaos: injected failure (fail_next_n)", http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	client, _ := New(time.Second)
	resp, err := client.Deliver(context.Background(), ports.DeliveryRequest{URL: srv.URL, Payload: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Deliver returned error for HTTP 503: %v", err)
	}
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", resp.StatusCode)
	}
	if !strings.Contains(resp.Body, "chaos: injected failure") {
		t.Fatalf("body = %q, want downstream error snippet", resp.Body)
	}
}

func TestDeliverParsesRetryAfterSecondsAndHTTPDate(t *testing.T) {
	tests := []struct {
		name   string
		header string
		want   time.Duration
	}{
		{"integer seconds", "7", 7 * time.Second},
		{"zero ignored", "0", 0},
		{"negative ignored", "-3", 0},
		{"invalid ignored", "soon", 0},
		{"http date", time.Now().Add(30 * time.Second).UTC().Format(http.TimeFormat), 30 * time.Second},
		{"past http date", time.Now().Add(-time.Minute).UTC().Format(http.TimeFormat), 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.header != "" {
					w.Header().Set("Retry-After", tc.header)
				}
				w.WriteHeader(http.StatusTooManyRequests)
			}))
			defer srv.Close()
			client, _ := New(time.Second)
			resp, err := client.Deliver(context.Background(), ports.DeliveryRequest{URL: srv.URL, Payload: []byte(`{}`)})
			if err != nil {
				t.Fatalf("Deliver: %v", err)
			}
			if tc.name == "http date" {
				if resp.RetryAfter < 28*time.Second || resp.RetryAfter > 31*time.Second {
					t.Fatalf("RetryAfter = %v, want ~30s", resp.RetryAfter)
				}
				return
			}
			if resp.RetryAfter != tc.want {
				t.Fatalf("RetryAfter = %v, want %v", resp.RetryAfter, tc.want)
			}
		})
	}
}

func TestDeliverTimeoutReturnsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client, _ := New(40 * time.Millisecond)
	start := time.Now()
	resp, err := client.Deliver(context.Background(), ports.DeliveryRequest{URL: srv.URL, Payload: []byte(`{}`)})
	if err == nil {
		t.Fatal("expected timeout error, got nil")
	}
	if resp.StatusCode != 0 {
		t.Fatalf("status = %d, want 0 on transport error", resp.StatusCode)
	}
	if elapsed := time.Since(start); elapsed > 250*time.Millisecond {
		t.Fatalf("Deliver took %v, timeout was 40ms", elapsed)
	}
}

func TestDeliverDoesNotFollowRedirects(t *testing.T) {
	var secondHits atomic.Int32
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		secondHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer second.Close()
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, second.URL+"/steal", http.StatusTemporaryRedirect)
	}))
	defer first.Close()

	client, _ := New(time.Second)
	resp, err := client.Deliver(context.Background(), ports.DeliveryRequest{URL: first.URL, Payload: []byte(`{"secret":"payload"}`)})
	if err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	if resp.StatusCode != http.StatusTemporaryRedirect {
		t.Fatalf("status = %d, want the raw 307", resp.StatusCode)
	}
	if secondHits.Load() != 0 {
		t.Fatal("client followed a redirect and leaked the payload to another host")
	}
}

func TestDeliverCapsResponseBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("x", 10_000)))
	}))
	defer srv.Close()
	client, _ := New(time.Second)
	resp, err := client.Deliver(context.Background(), ports.DeliveryRequest{URL: srv.URL, Payload: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	if len(resp.Body) != maxResponseBodyBytes {
		t.Fatalf("captured body length = %d, want capped at %d", len(resp.Body), maxResponseBodyBytes)
	}
}

func TestNewAndBadRequests(t *testing.T) {
	for _, d := range []time.Duration{0, -time.Second} {
		if _, err := New(d); err == nil {
			t.Fatalf("New(%v) should fail", d)
		}
	}
	client, _ := New(time.Second)
	if _, err := client.Deliver(context.Background(), ports.DeliveryRequest{URL: "://bad", Payload: []byte(`{}`)}); err == nil {
		t.Fatal("expected error for malformed URL")
	}
	if _, err := client.Deliver(context.Background(), ports.DeliveryRequest{URL: "http://127.0.0.1:1/unreachable", Payload: []byte(`{}`)}); err == nil {
		t.Fatal("expected connection error for closed port")
	}
}
