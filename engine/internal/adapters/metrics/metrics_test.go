package metrics

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"webhook-engine/internal/domain"
	"webhook-engine/internal/ports"
)

type fakeQueueStats struct {
	stats ports.QueueStats
	err   error
}

func (f fakeQueueStats) QueueStats(context.Context) (ports.QueueStats, error) {
	return f.stats, f.err
}

func scrape(t *testing.T, m *Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 {
		t.Fatalf("metrics status = %d", rec.Code)
	}
	return rec.Body.String()
}

func TestMetricsExposeApplicationAndQueueMetrics(t *testing.T) {
	m := New("webhook-test")
	m.RegisterQueueStats(fakeQueueStats{stats: ports.QueueStats{
		Statuses: map[domain.TaskStatus]int64{
			domain.StatusPending:  3,
			domain.StatusRetrying: 2,
		},
		DueTasks:         4,
		OldestDueSeconds: 12.5,
	}})
	m.RegisterTracedDropped(func() int64 { return 7 })

	m.ObserveIngest("paystack", domain.IngestCreated)
	m.ObserveIngest("paystack", domain.IngestDuplicate)
	m.ObserveIngest("stripe", domain.IngestHashConflict)
	m.ObserveDelivery("orders-service", domain.StatusSucceeded, false, 25*time.Millisecond)
	m.ObserveDelivery("orders-service", domain.StatusRetrying, false, 5*time.Millisecond)
	m.ObserveDelivery("orders-service", domain.StatusRetrying, true, 0)
	m.SetCircuitState("orders-service", "open")
	m.SetCircuitState("orders-service", "half_open")
	m.SetCircuitState("orders-service", "closed")
	m.ObserveHTTPRequest("POST", "POST /webhooks/{provider}", 202, 3*time.Millisecond)

	text := scrape(t, m)
	for _, want := range []string{
		`webhook_ingest_total{provider="paystack",result="created"} 1`,
		`webhook_ingest_total{provider="paystack",result="duplicate"} 1`,
		`webhook_ingest_total{provider="stripe",result="hash_conflict"} 1`,
		`webhook_delivery_attempts_total{target="orders-service",outcome="succeeded"} 1`,
		`webhook_delivery_attempts_total{target="orders-service",outcome="retrying"} 1`,
		`webhook_delivery_deferred_total{target="orders-service"} 1`,
		`webhook_delivery_duration_seconds_count{target="orders-service"} 2`,
		`webhook_circuit_state{target="orders-service"} 1`,
		`webhook_http_requests_total{method="POST",route="POST /webhooks/{provider}",status="202"} 1`,
		`webhook_queue_tasks{status="pending"} 3`,
		`webhook_queue_tasks{status="retrying"} 2`,
		`webhook_queue_tasks{status="succeeded"} 0`,
		`webhook_queue_due_tasks 4`,
		`webhook_queue_oldest_due_seconds 12.5`,
		`webhook_traced_spans_dropped 7`,
		"go_goroutines",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("metrics output missing %q\n%s", want, text)
		}
	}
}

func TestQueueCollectorOmitsValuesWhenStatsFail(t *testing.T) {
	m := New("webhook-test")
	m.RegisterQueueStats(fakeQueueStats{err: context.DeadlineExceeded})
	text := scrape(t, m)
	if strings.Contains(text, "webhook_queue_due_tasks") {
		t.Fatalf("failed queue stats should omit gauges, got:\n%s", text)
	}
}
