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
}

// DispatcherWorker claims due tasks from the TaskQueue and delivers them concurrently.
type DispatcherWorker struct {
	queue     ports.TaskQueue
	deliverer ports.TargetDeliverer
	tracer    ports.Tracer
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
	}
	return &DispatcherWorker{
		queue:     queue,
		deliverer: deliverer,
		tracer:    tracer,
		clock:     clock,
		ids:       ids,
		jitter:    jitter,
		logger:    logger,
		cfg:       cfg,
	}, nil
}

// Run polls until ctx is cancelled. It drains batches back-to-back while the queue is
// full and sleeps PollInterval otherwise. A batch that has been claimed is always
// finished (bounded by TaskTimeout) before Run returns, even during shutdown.
func (w *DispatcherWorker) Run(ctx context.Context) error {
	w.logger.Info("worker started",
		"worker_id", w.cfg.WorkerID,
		"batch_size", w.cfg.BatchSize,
		"poll_interval", w.cfg.PollInterval.String(),
		"lease", w.cfg.Lease.String(),
		"task_timeout", w.cfg.TaskTimeout.String(),
	)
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

// deliverTask performs one HTTP attempt, persists the outcome (fenced), and emits the
// worker span. Span tree: root webhook.receive → this deliver.<target> → downstream child.
func (w *DispatcherWorker) deliverTask(ctx context.Context, claimed domain.ClaimedTask) {
	task := claimed.Task
	attemptSpanID := w.ids.NewSpanID()
	attemptID := w.ids.NewUUID()
	start := w.clock.Now().UTC()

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
		"attempt":    strconv.Itoa(task.AttemptCount),
		"worker_id":  w.cfg.WorkerID,
		"task.id":    task.ID,
		"event.type": claimed.EventType,
	}

	success := deliverErr == nil && resp.StatusCode >= 200 && resp.StatusCode < 300
	var errMsg string
	if deliverErr == nil {
		code := resp.StatusCode
		outcome.HTTPStatus = &code
		tags["http.status"] = strconv.Itoa(code)
		if success {
			spanStatus = domain.SpanStatusOK
			outcome.Status = domain.StatusSucceeded
		} else {
			errMsg = fmt.Sprintf("non-2xx response: HTTP %d", code)
			if body := strings.TrimSpace(resp.Body); body != "" {
				errMsg += ": " + truncate(body, 200)
			}
		}
	} else {
		errMsg = "delivery error: " + deliverErr.Error()
	}

	if !success {
		outcome.Status = domain.FailureStatus(task.AttemptCount, task.MaxAttempts)
		outcome.ErrorMessage = truncate(errMsg, 1024)
		tags["error"] = truncate(errMsg, 200)
		if outcome.Status == domain.StatusRetrying {
			delay := domain.BackoffDelay(task.AttemptCount, w.jitter.Jitter())
			outcome.NextAttemptAt = end.Add(delay)
		}
	}

	applied, recordErr := w.queue.RecordAttempt(ctx, outcome)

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
