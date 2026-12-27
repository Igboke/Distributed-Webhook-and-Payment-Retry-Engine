// Package metrics is the Prometheus-text adapter for the engine. It implements the
// application telemetry port plus an HTTP handler for a dedicated, internal-only metrics
// listener. It is stdlib-only (the exposition format is simple and stable), keeping the
// engine's sole third-party dependency pgx while still speaking standard Prometheus text
// 0.0.4 that any Prometheus/OpenMetrics scraper can ingest.
package metrics

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"webhook-engine/internal/domain"
	"webhook-engine/internal/ports"
)

const contentType = "text/plain; version=0.0.4; charset=utf-8"

type metricFamily interface {
	write(*bytes.Buffer)
}

type labeledCounter struct {
	name, help string
	labelNames []string
	mu         sync.Mutex
	values     map[string]*labeledValue
}

type labeledValue struct {
	labels string
	value  float64
}

func newLabeledCounter(name, help string, labelNames ...string) *labeledCounter {
	return &labeledCounter{name: name, help: help, labelNames: labelNames, values: map[string]*labeledValue{}}
}

func (c *labeledCounter) inc(labelValues ...string) {
	labels, key := encodeLabels(c.labelNames, labelValues)
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.values[key]
	if !ok {
		entry = &labeledValue{labels: labels}
		c.values[key] = entry
	}
	entry.value++
}

func (c *labeledCounter) write(buf *bytes.Buffer) {
	buf.WriteString("# HELP " + c.name + " " + c.help + "\n")
	buf.WriteString("# TYPE " + c.name + " counter\n")
	c.mu.Lock()
	keys := make([]string, 0, len(c.values))
	for key := range c.values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		entry := c.values[key]
		fmt.Fprintf(buf, "%s%s %s\n", c.name, formatLabels(entry.labels), formatFloat(entry.value))
	}
	c.mu.Unlock()
}

type labeledGauge struct {
	name, help string
	labelNames []string
	mu         sync.Mutex
	values     map[string]*labeledValue
}

func newLabeledGauge(name, help string, labelNames ...string) *labeledGauge {
	return &labeledGauge{name: name, help: help, labelNames: labelNames, values: map[string]*labeledValue{}}
}

func (g *labeledGauge) set(value float64, labelValues ...string) {
	labels, key := encodeLabels(g.labelNames, labelValues)
	g.mu.Lock()
	defer g.mu.Unlock()
	entry, ok := g.values[key]
	if !ok {
		entry = &labeledValue{labels: labels}
		g.values[key] = entry
	}
	entry.value = value
}

func (g *labeledGauge) write(buf *bytes.Buffer) {
	buf.WriteString("# HELP " + g.name + " " + g.help + "\n")
	buf.WriteString("# TYPE " + g.name + " gauge\n")
	g.mu.Lock()
	keys := make([]string, 0, len(g.values))
	for key := range g.values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		entry := g.values[key]
		fmt.Fprintf(buf, "%s%s %s\n", g.name, formatLabels(entry.labels), formatFloat(entry.value))
	}
	g.mu.Unlock()
}

type histogramData struct {
	labels   string
	buckets  []uint64
	count    uint64
	sum      float64
	labelKey string
}

type labeledHistogram struct {
	name, help string
	labelNames []string
	buckets    []float64
	mu         sync.Mutex
	values     map[string]*histogramData
}

func newLabeledHistogram(name, help string, labelNames []string, buckets []float64) *labeledHistogram {
	return &labeledHistogram{name: name, help: help, labelNames: labelNames, buckets: buckets, values: map[string]*histogramData{}}
}

func (h *labeledHistogram) observe(value float64, labelValues ...string) {
	labels, key := encodeLabels(h.labelNames, labelValues)
	h.mu.Lock()
	defer h.mu.Unlock()
	entry, ok := h.values[key]
	if !ok {
		entry = &histogramData{labels: labels, buckets: make([]uint64, len(h.buckets)), labelKey: key}
		h.values[key] = entry
	}
	for i, upper := range h.buckets {
		if value <= upper {
			entry.buckets[i]++ // non-cumulative; made cumulative at exposition time
			break
		}
	}
	entry.count++
	entry.sum += value
}

func (h *labeledHistogram) write(buf *bytes.Buffer) {
	buf.WriteString("# HELP " + h.name + " " + h.help + "\n")
	buf.WriteString("# TYPE " + h.name + " histogram\n")
	h.mu.Lock()
	keys := make([]string, 0, len(h.values))
	for key := range h.values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		entry := h.values[key]
		var cumulative uint64
		for i, upper := range h.buckets {
			cumulative += entry.buckets[i]
			labels := joinLabels(entry.labels, `le="`+formatFloat(upper)+`"`)
			fmt.Fprintf(buf, "%s_bucket%s %d\n", h.name, formatLabels(labels), cumulative)
		}
		labels := joinLabels(entry.labels, `le="+Inf"`)
		fmt.Fprintf(buf, "%s_bucket%s %d\n", h.name, formatLabels(labels), entry.count)
		fmt.Fprintf(buf, "%s_sum%s %s\n", h.name, formatLabels(entry.labels), formatFloat(entry.sum))
		fmt.Fprintf(buf, "%s_count%s %d\n", h.name, formatLabels(entry.labels), entry.count)
	}
	h.mu.Unlock()
}

// Metrics owns the engine's metric families and serves Prometheus text exposition.
type Metrics struct {
	service string

	ingestTotal      *labeledCounter
	deliveryTotal    *labeledCounter
	deliveryDeferred *labeledCounter
	deliveryLatency  *labeledHistogram
	circuitState     *labeledGauge
	httpRequests     *labeledCounter
	httpLatency      *labeledHistogram

	queueStats    ports.QueueStatsProvider
	tracedDropped func() int64
}

// New builds an empty registry with all engine metric instruments registered.
func New(service string) *Metrics {
	return &Metrics{
		service: service,
		ingestTotal: newLabeledCounter(
			"webhook_ingest_total",
			"Verified webhook ingestion outcomes by provider and result.",
			"provider", "result",
		),
		deliveryTotal: newLabeledCounter(
			"webhook_delivery_attempts_total",
			"Worker delivery attempts by target and task outcome.",
			"target", "outcome",
		),
		deliveryDeferred: newLabeledCounter(
			"webhook_delivery_deferred_total",
			"Tasks deferred without an HTTP call by an open circuit breaker.",
			"target",
		),
		deliveryLatency: newLabeledHistogram(
			"webhook_delivery_duration_seconds",
			"HTTP delivery attempt latency by target.",
			[]string{"target"},
			[]float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5},
		),
		circuitState: newLabeledGauge(
			"webhook_circuit_state",
			"Per-target worker circuit breaker state (1=closed, 0.5=half_open, 0=open).",
			"target",
		),
		httpRequests: newLabeledCounter(
			"webhook_http_requests_total",
			"HTTP API requests by method, route pattern, and status.",
			"method", "route", "status",
		),
		httpLatency: newLabeledHistogram(
			"webhook_http_request_duration_seconds",
			"HTTP API request latency by method and route pattern.",
			[]string{"method", "route"},
			[]float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5},
		),
	}
}

// RegisterQueueStats registers scrape-time queue gauges backed by the task store.
func (m *Metrics) RegisterQueueStats(provider ports.QueueStatsProvider) {
	m.queueStats = provider
}

// RegisterTracedDropped exposes a gauge backed by the Traced exporter drop counter.
func (m *Metrics) RegisterTracedDropped(dropped func() int64) {
	m.tracedDropped = dropped
}

// Handler returns the Prometheus text exposition handler.
func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var buf bytes.Buffer
		families := []metricFamily{
			m.ingestTotal, m.deliveryTotal, m.deliveryDeferred, m.deliveryLatency,
			m.circuitState, m.httpRequests, m.httpLatency,
		}
		for _, family := range families {
			family.write(&buf)
		}
		m.writeQueueStats(&buf)
		if m.tracedDropped != nil {
			buf.WriteString("# HELP webhook_traced_spans_dropped Spans dropped by the Traced exporter.\n")
			buf.WriteString("# TYPE webhook_traced_spans_dropped gauge\n")
			fmt.Fprintf(&buf, "webhook_traced_spans_dropped %d\n", m.tracedDropped())
		}
		buf.WriteString("# HELP go_goroutines Number of goroutines that currently exist.\n")
		buf.WriteString("# TYPE go_goroutines gauge\n")
		fmt.Fprintf(&buf, "go_goroutines %d\n", runtime.NumGoroutine())

		w.Header().Set("Content-Type", contentType)
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodHead {
			return
		}
		_, _ = w.Write(buf.Bytes())
	})
}

func (m *Metrics) writeQueueStats(buf *bytes.Buffer) {
	if m.queueStats == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stats, err := m.queueStats.QueueStats(ctx)
	if err != nil {
		return // omit gauges rather than export misleading zeros
	}
	buf.WriteString("# HELP webhook_queue_tasks Current delivery task count by status.\n")
	buf.WriteString("# TYPE webhook_queue_tasks gauge\n")
	for _, status := range []domain.TaskStatus{
		domain.StatusPending, domain.StatusProcessing, domain.StatusSucceeded,
		domain.StatusRetrying, domain.StatusDeadLetter,
	} {
		fmt.Fprintf(buf, "webhook_queue_tasks{status=%q} %d\n", string(status), stats.Statuses[status])
	}
	buf.WriteString("# HELP webhook_queue_due_tasks Tasks currently due for delivery (including expired leases).\n")
	buf.WriteString("# TYPE webhook_queue_due_tasks gauge\n")
	fmt.Fprintf(buf, "webhook_queue_due_tasks %d\n", stats.DueTasks)
	buf.WriteString("# HELP webhook_queue_oldest_due_seconds Age in seconds of the oldest currently due task.\n")
	buf.WriteString("# TYPE webhook_queue_oldest_due_seconds gauge\n")
	fmt.Fprintf(buf, "webhook_queue_oldest_due_seconds %s\n", formatFloat(stats.OldestDueSeconds))
}

// ObserveIngest implements ports.Metrics.
func (m *Metrics) ObserveIngest(provider string, result domain.IngestResult) {
	label := "unknown"
	switch result {
	case domain.IngestCreated:
		label = "created"
	case domain.IngestDuplicate:
		label = "duplicate"
	case domain.IngestHashConflict:
		label = "hash_conflict"
	}
	m.ingestTotal.inc(provider, label)
}

// ObserveDelivery implements ports.Metrics.
func (m *Metrics) ObserveDelivery(target string, outcome domain.TaskStatus, skipped bool, duration time.Duration) {
	if skipped {
		m.deliveryDeferred.inc(target)
		return
	}
	m.deliveryTotal.inc(target, string(outcome))
	m.deliveryLatency.observe(duration.Seconds(), target)
}

// SetCircuitState implements ports.Metrics.
func (m *Metrics) SetCircuitState(target, state string) {
	value := 0.0
	switch state {
	case "closed":
		value = 1
	case "half_open":
		value = 0.5
	}
	m.circuitState.set(value, target)
}

// ObserveHTTPRequest records one API request. It satisfies httpapi's local metrics port.
func (m *Metrics) ObserveHTTPRequest(method, route string, status int, duration time.Duration) {
	m.httpRequests.inc(method, route, strconv.Itoa(status))
	m.httpLatency.observe(duration.Seconds(), method, route)
}

// Serve runs the internal metrics HTTP server until ctx is cancelled. It returns nil on
// graceful shutdown. Bind it to an internal address (Compose never publishes it).
func Serve(ctx context.Context, addr string, handler http.Handler, logger *slog.Logger) error {
	if addr == "" {
		return nil
	}
	if logger == nil {
		logger = slog.Default()
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = srv.Shutdown(shutdownCtx)
		case <-done:
		}
	}()
	logger.Info("metrics server listening", "addr", addr)
	err := srv.ListenAndServe()
	close(done)
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func encodeLabels(names, values []string) (labels, key string) {
	if len(values) == 0 {
		return "", ""
	}
	var b strings.Builder
	for i, v := range values {
		if i > 0 {
			b.WriteByte(',')
		}
		name := ""
		if i < len(names) {
			name = names[i]
		}
		b.WriteString(name)
		b.WriteString(`="`)
		b.WriteString(escapeLabel(v))
		b.WriteByte('"')
	}
	labels = b.String()
	return labels, labels
}

func escapeLabel(value string) string {
	replacer := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
	return replacer.Replace(value)
}

func joinLabels(base, extra string) string {
	if base == "" {
		return extra
	}
	return base + "," + extra
}

func formatLabels(labels string) string {
	if labels == "" {
		return ""
	}
	return "{" + labels + "}"
}

func formatFloat(value float64) string {
	return strconv.FormatFloat(value, 'g', -1, 64)
}
