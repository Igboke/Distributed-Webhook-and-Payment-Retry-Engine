// Package traced exports spans to a Traced instance over its native JSON API.
//
// The exporter is deliberately best-effort and asynchronous: Record never blocks the
// business path, a background goroutine batches spans and POSTs them to
// {TRACED_URL}/spans, and spans are dropped (and counted) if the buffer is full or the
// receiver is unhealthy. Telemetry must never slow down or fail a payment.
package traced

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"webhook-engine/internal/domain"
)

const (
	DefaultBatchSize     = 64
	DefaultFlushInterval = time.Second
	DefaultBufferSize    = 2048
	DefaultClientTimeout = 5 * time.Second
)

// Config configures the Traced exporter. Zero values for the tuning fields select the
// package defaults.
type Config struct {
	Endpoint      string // base URL, e.g. http://api:8080 (must include scheme and host)
	APIKey        string // optional; when empty the X-API-Key header is omitted
	BatchSize     int
	FlushInterval time.Duration
	BufferSize    int
	ClientTimeout time.Duration
	Logger        *slog.Logger
}

// Client is a buffered asynchronous Tracer implementation. It satisfies ports.Tracer.
type Client struct {
	cfg        Config
	endpoint   string
	httpClient *http.Client
	logger     *slog.Logger

	queue   chan domain.Span
	stop    chan struct{}
	done    chan struct{}
	closeMu sync.Once
	closed  atomic.Bool

	dropped atomic.Int64
}

// wireSpan is the exact Traced wire contract: Unix-nanosecond timestamps and an optional
// parent_span_id that is omitted for root spans.
type wireSpan struct {
	TraceID      string            `json:"trace_id"`
	SpanID       string            `json:"span_id"`
	ParentSpanID string            `json:"parent_span_id,omitempty"`
	Service      string            `json:"service"`
	Operation    string            `json:"operation"`
	StartTime    int64             `json:"start_time"`
	EndTime      int64             `json:"end_time"`
	Status       string            `json:"status"`
	Tags         map[string]string `json:"tags"`
}

type wireBatch struct {
	Spans []wireSpan `json:"spans"`
}

// New validates cfg, applies defaults, and starts the background exporter goroutine.
func New(cfg Config) (*Client, error) {
	raw := strings.TrimSpace(cfg.Endpoint)
	if raw == "" {
		return nil, errors.New("traced: endpoint is required")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("traced: endpoint %q must be an absolute http(s) URL", cfg.Endpoint)
	}
	if cfg.BatchSize == 0 {
		cfg.BatchSize = DefaultBatchSize
	}
	if cfg.FlushInterval == 0 {
		cfg.FlushInterval = DefaultFlushInterval
	}
	if cfg.BufferSize == 0 {
		cfg.BufferSize = DefaultBufferSize
	}
	if cfg.ClientTimeout == 0 {
		cfg.ClientTimeout = DefaultClientTimeout
	}
	switch {
	case cfg.BatchSize < 0:
		return nil, errors.New("traced: batch size must not be negative")
	case cfg.FlushInterval < 0:
		return nil, errors.New("traced: flush interval must not be negative")
	case cfg.BufferSize < 0:
		return nil, errors.New("traced: buffer size must not be negative")
	case cfg.ClientTimeout < 0:
		return nil, errors.New("traced: client timeout must not be negative")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	cfg.Endpoint = strings.TrimRight(raw, "/")

	c := &Client{
		cfg:        cfg,
		endpoint:   cfg.Endpoint,
		httpClient: &http.Client{Timeout: cfg.ClientTimeout},
		logger:     cfg.Logger,
		queue:      make(chan domain.Span, cfg.BufferSize),
		stop:       make(chan struct{}),
		done:       make(chan struct{}),
	}
	go c.run()
	return c, nil
}

// Record enqueues a span without blocking. If the buffer is full or the client is
// closing, the span is dropped and counted. The span's tags are copied so the caller may
// reuse its map safely.
func (c *Client) Record(span domain.Span) {
	tags := make(map[string]string, len(span.Tags))
	for k, v := range span.Tags {
		tags[k] = v
	}
	span.Tags = tags
	if c.closed.Load() {
		c.dropped.Add(1)
		return
	}
	select {
	case c.queue <- span:
	case <-c.stop:
		c.dropped.Add(1)
	default:
		c.dropped.Add(1)
	}
}

// Close stops accepting spans, drains what is already buffered, flushes the final
// batches, and waits for the background goroutine. It is safe to call more than once.
// If ctx expires first, Close returns ctx.Err(); the goroutine finishes on its own.
func (c *Client) Close(ctx context.Context) error {
	c.closeMu.Do(func() {
		c.closed.Store(true)
		close(c.stop)
	})
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Dropped returns how many spans were dropped (buffer overflow, shutdown race, or
// failed export). Useful for diagnostics and tests.
func (c *Client) Dropped() int64 { return c.dropped.Load() }

func (c *Client) run() {
	defer close(c.done)
	ticker := time.NewTicker(c.cfg.FlushInterval)
	defer ticker.Stop()

	batch := make([]domain.Span, 0, c.cfg.BatchSize)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		c.export(batch)
		batch = batch[:0]
	}

	for {
		select {
		case span := <-c.queue:
			batch = append(batch, span)
			if len(batch) >= c.cfg.BatchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-c.stop:
			// Drain everything already queued, then flush whatever is left. No new
			// sends can succeed reliably after stop is closed (Record may still race
			// one span into the buffer; that span is counted as dropped by Record's
			// stop branch or simply left behind, never blocking shutdown).
			for {
				select {
				case span := <-c.queue:
					batch = append(batch, span)
					if len(batch) >= c.cfg.BatchSize {
						flush()
					}
				default:
					flush()
					return
				}
			}
		}
	}
}

func (c *Client) export(spans []domain.Span) {
	batch := wireBatch{Spans: make([]wireSpan, 0, len(spans))}
	for _, s := range spans {
		batch.Spans = append(batch.Spans, toWire(s))
	}
	body, err := json.Marshal(batch)
	if err != nil {
		c.dropped.Add(int64(len(spans)))
		c.logger.Warn("traced: failed to marshal spans; dropping batch", "spans", len(spans), "error", err)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), c.cfg.ClientTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint+"/spans", bytes.NewReader(body))
	if err != nil {
		c.dropped.Add(int64(len(spans)))
		c.logger.Warn("traced: failed to build export request; dropping batch", "spans", len(spans), "error", err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "webhook-engine-traced-exporter/1.0")
	if c.cfg.APIKey != "" {
		req.Header.Set("X-API-Key", c.cfg.APIKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		c.dropped.Add(int64(len(spans)))
		c.logger.Warn("traced: span export failed; dropping batch", "spans", len(spans), "error", err)
		return
	}
	// Drain a bounded amount so the connection can be reused, then close.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		c.dropped.Add(int64(len(spans)))
		c.logger.Warn("traced: span export rejected; dropping batch", "spans", len(spans), "status", resp.StatusCode)
	}
}

func toWire(s domain.Span) wireSpan {
	start := s.StartTime.UnixNano()
	end := s.EndTime.UnixNano()
	if end < start {
		end = start
	}
	tags := s.Tags
	if tags == nil {
		tags = map[string]string{}
	}
	status := s.Status
	if status == "" {
		status = domain.SpanStatusOK
	}
	return wireSpan{
		TraceID:      s.TraceID,
		SpanID:       s.SpanID,
		ParentSpanID: s.ParentSpanID,
		Service:      s.Service,
		Operation:    s.Operation,
		StartTime:    start,
		EndTime:      end,
		Status:       status,
		Tags:         tags,
	}
}
