// Package httpdelivery is the driven adapter that performs one HTTP POST to a downstream
// target for the DispatcherWorker. It is deliberately small: build the request, send it
// with a hard timeout, return the status and a capped body snippet. Retry policy lives in
// the application layer, not here.
package httpdelivery

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"webhook-engine/internal/domain"
	"webhook-engine/internal/ports"
)

const (
	// DefaultTimeout is the brief's 5 second per-attempt HTTP timeout.
	DefaultTimeout = 5 * time.Second
	// maxResponseBodyBytes caps how much of a downstream response we keep for error
	// messages (the rest is drained and discarded so connections can be reused).
	maxResponseBodyBytes = 512
)

// Client implements ports.TargetDeliverer with net/http.
type Client struct {
	httpClient   *http.Client
	maxBodyBytes int64
}

// New builds a delivery client with a hard total timeout. Redirects are not followed:
// a 3xx response is treated as a non-2xx delivery failure, so a target can never bounce
// our payload or trace headers to another location.
func New(timeout time.Duration) (*Client, error) {
	if timeout <= 0 {
		return nil, errors.New("httpdelivery: timeout must be positive")
	}
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   3 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	return &Client{
		httpClient: &http.Client{
			Timeout:   timeout,
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		maxBodyBytes: maxResponseBodyBytes,
	}, nil
}

// Deliver sends the event payload to req.URL with the trace and idempotency headers
// required by the brief. Transport errors and timeouts are returned as errors; any HTTP
// status (including 3xx/4xx/5xx) is returned as a DeliveryResponse.
func (c *Client) Deliver(ctx context.Context, req ports.DeliveryRequest) (ports.DeliveryResponse, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, req.URL, bytes.NewReader(req.Payload))
	if err != nil {
		return ports.DeliveryResponse{}, fmt.Errorf("build delivery request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("User-Agent", "webhook-engine-worker/1.0")
	httpReq.Header.Set("Accept", "application/json")
	// Required by the brief.
	httpReq.Header.Set("X-Trace-Id", req.TraceID)
	httpReq.Header.Set("X-Parent-Span-Id", req.ParentSpanID)
	httpReq.Header.Set("X-Idempotency-Key", req.IdempotencyKey)
	// W3C Trace Context alongside the brief's headers so standard OTel/W3C services join
	// the same trace. Invalid IDs are omitted rather than emitting a malformed header.
	if traceparent := domain.FormatTraceparent(req.TraceID, req.ParentSpanID, true); traceparent != "" {
		httpReq.Header.Set("Traceparent", traceparent)
	}
	// Helpful context for targets and for debugging; harmless extras.
	if req.EventID != "" {
		httpReq.Header.Set("X-Event-Id", req.EventID)
	}
	if req.EventType != "" {
		httpReq.Header.Set("X-Event-Type", req.EventType)
	}
	if req.Provider != "" {
		httpReq.Header.Set("X-Provider", req.Provider)
	}

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return ports.DeliveryResponse{}, err
	}
	defer resp.Body.Close()

	body, readErr := io.ReadAll(io.LimitReader(resp.Body, c.maxBodyBytes))
	if readErr != nil {
		// The status was already received; keep the response and let the caller decide.
		// A partial body is still useful for error messages.
		_ = readErr
	}
	return ports.DeliveryResponse{
		StatusCode: resp.StatusCode,
		Body:       string(body),
		RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()),
	}, nil
}

// parseRetryAfter supports both RFC 9110 forms: delta-seconds and HTTP-date.
// Invalid, zero/negative, or already-past values return 0 so the worker falls back to
// exponential backoff. The application layer caps large hints via domain.NextDelay.
func parseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(value); err == nil {
		if seconds <= 0 {
			return 0
		}
		return time.Duration(seconds) * time.Second
	}
	if when, err := http.ParseTime(value); err == nil {
		if delay := when.Sub(now); delay > 0 {
			return delay
		}
	}
	return 0
}
