package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	"webhook-engine/internal/domain"
	"webhook-engine/internal/ports"
)

// WorkerConfig is the dispatcher's policy and timing configuration.
type WorkerConfig struct {
	WorkerID     string
	BatchSize    int
	PollInterval time.Duration
	Lease        time.Duration
	// TaskTimeout bounds one claim's entire delivery + record cycle. Config validates
	// HTTPTimeout < TaskTimeout < Lease so a live claim can never be reclaimed.
	TaskTimeout time.Duration
	// CircuitFailureThreshold consecutive transient failures open a per-target breaker;
	// after CircuitCooldown one half-open probe is allowed before reopening/closing.
	CircuitFailureThreshold int
	CircuitCooldown         time.Duration
}

// DispatcherWorker claims due tasks from the TaskQueue and delivers them concurrently.
type DispatcherWorker struct {
	queue     ports.TaskQueue
	deliverer ports.TargetDeliverer
	tracer    ports.Tracer
	metrics   ports.Metrics
	signal    ports.TaskSignal
	circuits  *circuitBreaker
	clock     ports.Clock
	ids       ports.IDGenerator
	jitter    ports.JitterSource
	logger    *slog.Logger
	cfg       WorkerConfig
}

// NewDispatcherWorker validates dependencies/config and constructs the worker.
func NewDispatcherWorker(
	queue ports.TaskQueue,
	deliverer ports.TargetDeliverer,
	tracer ports.Tracer,
	metrics ports.Metrics,
	signal ports.TaskSignal,
	clock ports.Clock,
	ids ports.IDGenerator,
	jitter ports.JitterSource,
	logger *slog.Logger,
	cfg WorkerConfig,
) (*DispatcherWorker, error) {
	switch {
	case queue == nil:
		return nil, errors.New("worker: task queue is required")
	case deliverer == nil:
		return nil, errors.New("worker: target deliverer is required")
	case tracer == nil:
		return nil, errors.New("worker: tracer is required")
	case metrics == nil:
		return nil, errors.New("worker: metrics is required")
	case signal == nil:
		return nil, errors.New("worker: task signal is required")
	case clock == nil:
		return nil, errors.New("worker: clock is required")
	case ids == nil:
		return nil, errors.New("worker: id generator is required")
	case jitter == nil:
		return nil, errors.New("worker: jitter source is required")
	case logger == nil:
		return nil, errors.New("worker: logger is required")
	case cfg.WorkerID == "":
		return nil, errors.New("worker: worker ID is required")
	case cfg.BatchSize <= 0:
		return nil, errors.New("worker: batch size must be positive")
	case cfg.PollInterval <= 0:
		return nil, errors.New("worker: poll interval must be positive")
	case cfg.Lease <= 0:
		return nil, errors.New("worker: lease must be positive")
	case cfg.TaskTimeout <= 0:
		return nil, errors.New("worker: task timeout must be positive")
	case cfg.TaskTimeout >= cfg.Lease:
		return nil, errors.New("worker: task timeout must be shorter than the lease")
	case cfg.CircuitFailureThreshold <= 0:
		return nil, errors.New("worker: circuit failure threshold must be positive")
	case cfg.CircuitCooldown <= 0:
		return nil, errors.New("worker: circuit cooldown must be positive")
	}
	return &DispatcherWorker{
		queue:     queue,
		deliverer: deliverer,
		tracer:    tracer,
		metrics:   metrics,
		signal:    signal,
		circuits:  newCircuitBreaker(cfg.CircuitFailureThreshold, cfg.CircuitCooldown, metrics),
		clock:     clock,
		ids:       ids,
		jitter:    jitter,
		logger:    logger,
		cfg:       cfg,
	}, nil
}

// Run polls until ctx is cancelled. It drains batches back-to-back while the queue is
// full and sleeps PollInterval otherwise, waking immediately on a PostgreSQL LISTEN/NOTIFY
// signal (the poll is the durable fallback if a notification is missed). A batch that has
// been claimed is always finished (bounded by TaskTimeout) before Run returns.
func (w *DispatcherWorker) Run(ctx context.Context) error {
	w.logger.Info("worker started",
		"worker_id", w.cfg.WorkerID,
		"batch_size", w.cfg.BatchSize,
		"poll_interval", w.cfg.PollInterval.String(),
		"lease", w.cfg.Lease.String(),
		"task_timeout", w.cfg.TaskTimeout.String(),
		"circuit_failure_threshold", w.cfg.CircuitFailureThreshold,
		"circuit_cooldown", w.cfg.CircuitCooldown.String(),
	)

	wake := make(chan struct{}, 1)
	go func() {
		err := w.signal.ListenTaskAvailable(ctx, func() {
			select {
			case wake <- struct{}{}:
			default:
			}
		})
		if err != nil && ctx.Err() == nil {
			w.logger.Warn("task signal listener stopped; polling continues",
				"worker_id", w.cfg.WorkerID,
				"error", err,
			)
		}
	}()

	for {
		if ctx.Err() != nil {
			w.logger.Info("worker stopped", "worker_id", w.cfg.WorkerID)
			return nil
		}
		claimed, err := w.ProcessBatch(ctx)
		if err != nil && ctx.Err() == nil {
			w.logger.Error("worker batch failed", "worker_id", w.cfg.WorkerID, "error", err)
		}
		if ctx.Err() != nil {
			w.logger.Info("worker stopped", "worker_id", w.cfg.WorkerID)
			return nil
		}
		if err == nil && claimed >= w.cfg.BatchSize {
			continue // queue is busy: claim the next batch immediately
		}
		timer := time.NewTimer(w.cfg.PollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			w.logger.Info("worker stopped", "worker_id", w.cfg.WorkerID)
			return nil
		case <-wake:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-timer.C:
		}
	}
}

// ProcessBatch claims up to BatchSize due tasks and delivers them concurrently, waiting
// for every task in the batch before returning. It returns the number of claimed tasks.
func (w *DispatcherWorker) ProcessBatch(ctx context.Context) (int, error) {
	tasks, err := w.queue.ClaimDueTasks(ctx, w.cfg.BatchSize, w.cfg.Lease)
	if err != nil {
		return 0, fmt.Errorf("claim due tasks: %w", err)
	}
	if len(tasks) == 0 {
		return 0, nil
	}

	var wg sync.WaitGroup
	for _, claimed := range tasks {
		wg.Add(1)
		go func(task domain.ClaimedTask) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					// Do not record an outcome: the lease expires and another claim retries.
					// Still feed the breaker so a panic during a half-open probe cannot leave
					// the target stuck half-open forever.
					w.circuits.record(task.Task.TargetName, time.Now().UTC(), false, true)
					w.logger.Error("panic while delivering task; lease will expire for recovery",
						"worker_id", w.cfg.WorkerID,
						"task_id", task.Task.ID,
						"panic", fmt.Sprint(r),
						"stack", string(debug.Stack()),
					)
				}
			}()
			// The delivery context is detached from the claim loop's cancellation so a
			// graceful shutdown lets in-flight work finish and persist its result.
			taskCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.TaskTimeout)
			defer cancel()
			w.deliverTask(taskCtx, task)
		}(claimed)
	}
	wg.Wait()
	return len(tasks), nil
}

// deliverTask performs one HTTP attempt (or a circuit-breaker deferral), persists the
// outcome (fenced), updates metrics, and emits the worker span. Span tree: root
// webhook.receive → this deliver.<target> → downstream child.
func (w *DispatcherWorker) deliverTask(ctx context.Context, claimed domain.ClaimedTask) {
	task := claimed.Task
	start := w.clock.Now().UTC()

	// Circuit breaker check happens before any HTTP call. Open circuits defer the task
	// without consuming an attempt (no audit row; attempt_count restored by the store).
	if allowed, retryAt := w.circuits.allow(task.TargetName, start); !allowed {
		w.deferTask(ctx, task, claimed, retryAt, start)
		return
	}

	attemptSpanID := w.ids.NewSpanID()
	attemptID := w.ids.NewUUID()

	resp, deliverErr := w.deliverer.Deliver(ctx, ports.DeliveryRequest{
		URL:            task.TargetURL,
		Payload:        claimed.Payload,
		TargetName:     task.TargetName,
		EventID:        task.EventID,
		EventType:      claimed.EventType,
		Provider:       string(claimed.Provider),
		TraceID:        claimed.TraceID,
		ParentSpanID:   attemptSpanID, // the target's span is a child of this attempt span
		IdempotencyKey: task.ID,
	})

	end := w.clock.Now().UTC()
	if end.Before(start) {
		end = start
	}
	duration := end.Sub(start)

	outcome := domain.AttemptOutcome{
		AttemptID:     attemptID,
		TaskID:        task.ID,
		Version:       task.Version,
		AttemptNumber: task.AttemptCount,
		WorkerID:      w.cfg.WorkerID,
		SpanID:        attemptSpanID,
		Duration:      duration,
		CompletedAt:   end,
	}
	spanStatus := domain.SpanStatusError
	tags := map[string]string{
		"attempt":      strconv.Itoa(task.AttemptCount),
		"max_attempts": strconv.Itoa(task.MaxAttempts),
		"worker_id":    w.cfg.WorkerID,
		"task.id":      task.ID,
		"event.type":   claimed.EventType,
	}

	success := deliverErr == nil && resp.StatusCode >= 200 && resp.StatusCode < 300
	retryable := false
	var errMsg string
	if deliverErr == nil {
		code := resp.StatusCode
		outcome.HTTPStatus = &code
		tags["http.status"] = strconv.Itoa(code)
		if success {
			spanStatus = domain.SpanStatusOK
			outcome.Status = domain.StatusSucceeded
		} else {
			retryable = domain.IsRetryableHTTPStatus(code)
			errMsg = fmt.Sprintf("non-2xx response: HTTP %d", code)
			if body := strings.TrimSpace(resp.Body); body != "" {
				errMsg += ": " + truncate(body, 200)
			}
		}
	} else {
		retryable = true // transport errors and timeouts are transient
		errMsg = "delivery error: " + deliverErr.Error()
	}

	if !success {
		outcome.Status = domain.FailureStatusFor(task.AttemptCount, task.MaxAttempts, retryable)
		outcome.ErrorMessage = truncate(errMsg, 1024)
		tags["error"] = truncate(errMsg, 200)
		failureClass := "permanent"
		if retryable {
			failureClass = "transient"
		}
		tags["failure.class"] = failureClass
		if outcome.Status == domain.StatusRetrying {
			delay := domain.NextDelay(task.AttemptCount, w.jitter.Jitter(), resp.RetryAfter)
			outcome.NextAttemptAt = end.Add(delay)
			tags["retry.after_ms"] = strconv.FormatInt(delay.Milliseconds(), 10)
		}
	}
	tags["task.outcome"] = string(outcome.Status)

	// Update the breaker before persisting so subsequent tasks in this batch see it.
	w.circuits.record(task.TargetName, end, success, !success && retryable)

	applied, recordErr := w.queue.RecordAttempt(ctx, outcome)
	w.metrics.ObserveDelivery(task.TargetName, outcome.Status, false, duration)

	logAttrs := []any{
		"worker_id", w.cfg.WorkerID,
		"task_id", task.ID,
		"target", task.TargetName,
		"attempt", task.AttemptCount,
		"status", string(outcome.Status),
		"duration_ms", duration.Milliseconds(),
		"trace_id", claimed.TraceID,
	}
	if outcome.HTTPStatus != nil {
		logAttrs = append(logAttrs, "http_status", *outcome.HTTPStatus)
	}
	if outcome.ErrorMessage != "" {
		logAttrs = append(logAttrs, "error", outcome.ErrorMessage)
	}
	if outcome.Status == domain.StatusRetrying && !outcome.NextAttemptAt.IsZero() {
		logAttrs = append(logAttrs, "next_attempt_at", outcome.NextAttemptAt.Format(time.RFC3339Nano))
	}
	switch {
	case recordErr != nil:
		w.logger.Error("failed to record delivery attempt", append(logAttrs, "record_error", recordErr.Error())...)
	case !applied:
		w.logger.Warn("stale delivery result fenced out; task was replayed or reclaimed", logAttrs...)
	default:
		w.logger.Info("delivery attempt recorded", logAttrs...)
	}

	// Emit the worker span regardless of whether the fence applied: the HTTP call happened.
	w.tracer.Record(domain.Span{
		TraceID:      claimed.TraceID,
		SpanID:       attemptSpanID,
		ParentSpanID: claimed.RootSpanID,
		Service:      domain.ServiceWebhookWorker,
		Operation:    "deliver." + task.TargetName,
		StartTime:    start,
		EndTime:      end,
		Status:       spanStatus,
		Tags:         tags,
	})
}

// deferTask records a circuit-breaker deferral without making an HTTP call or writing an
// attempt audit row. The Postgres store decrements the claim's attempt_count so the retry
// budget is preserved and schedules the task for when the breaker may allow a probe.
func (w *DispatcherWorker) deferTask(ctx context.Context, task domain.DeliveryTask, claimed domain.ClaimedTask, retryAt, now time.Time) {
	if retryAt.Before(now) {
		retryAt = now
	}
	errMsg := fmt.Sprintf("circuit open for target %s; retry after %s",
		task.TargetName, retryAt.UTC().Format(time.RFC3339Nano))
	outcome := domain.AttemptOutcome{
		TaskID:        task.ID,
		Version:       task.Version,
		AttemptNumber: task.AttemptCount,
		WorkerID:      w.cfg.WorkerID,
		Status:        domain.StatusRetrying,
		Skipped:       true,
		ErrorMessage:  truncate(errMsg, 1024),
		NextAttemptAt: retryAt.UTC(),
		CompletedAt:   now.UTC(),
	}
	applied, err := w.queue.RecordAttempt(ctx, outcome)
	w.metrics.ObserveDelivery(task.TargetName, domain.StatusRetrying, true, 0)
	logAttrs := []any{
		"worker_id", w.cfg.WorkerID,
		"task_id", task.ID,
		"target", task.TargetName,
		"attempt", task.AttemptCount,
		"status", "deferred",
		"next_attempt_at", retryAt.UTC().Format(time.RFC3339Nano),
		"trace_id", claimed.TraceID,
	}
	switch {
	case err != nil:
		w.logger.Error("failed to defer task after circuit breaker", append(logAttrs, "record_error", err.Error())...)
	case !applied:
		w.logger.Warn("stale circuit deferral fenced out; task was replayed or reclaimed", logAttrs...)
	default:
		w.logger.Warn("delivery deferred by circuit breaker", logAttrs...)
	}
}

// truncate shortens s to at most max runes so error messages and span tags stay bounded.
func truncate(s string, max int) string {
	if max <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= max {
		return s
	}
	return string(runes[:max]) + "…"
}
