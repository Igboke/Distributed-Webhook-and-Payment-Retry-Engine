// Package app contains the application use cases. It depends only on domain and ports.
package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"webhook-engine/internal/domain"
	"webhook-engine/internal/ports"
)

// ReceiverConfig holds the receiver's policy inputs.
type ReceiverConfig struct {
	WebhookSecret string
	Targets       []domain.DeliveryTarget
	MaxAttempts   int
}

// ReceiverService verifies, deduplicates, and atomically ingests webhooks.
type ReceiverService struct {
	repo    ports.EventIngestor
	tracer  ports.Tracer
	metrics ports.Metrics
	clock   ports.Clock
	ids     ports.IDGenerator
	cfg     ReceiverConfig
}

// NewReceiverService validates dependencies and policy, then constructs the service.
func NewReceiverService(repo ports.EventIngestor, tracer ports.Tracer, metrics ports.Metrics, clock ports.Clock, ids ports.IDGenerator, cfg ReceiverConfig) (*ReceiverService, error) {
	if repo == nil {
		return nil, errors.New("receiver: event ingestor is required")
	}
	if tracer == nil {
		return nil, errors.New("receiver: tracer is required")
	}
	if metrics == nil {
		return nil, errors.New("receiver: metrics are required")
	}
	if clock == nil {
		return nil, errors.New("receiver: clock is required")
	}
	if ids == nil {
		return nil, errors.New("receiver: id generator is required")
	}
	if cfg.WebhookSecret == "" {
		return nil, errors.New("receiver: webhook secret is required")
	}
	if len(cfg.Targets) == 0 {
		return nil, errors.New("receiver: at least one delivery target is required")
	}
	for _, t := range cfg.Targets {
		if t.Name == "" || t.URL == "" {
			return nil, errors.New("receiver: every delivery target needs a name and URL")
		}
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = domain.DefaultMaxAttempts
	}
	return &ReceiverService{repo: repo, tracer: tracer, metrics: metrics, clock: clock, ids: ids, cfg: cfg}, nil
}

// ReceiveInput is a raw webhook as received by the HTTP adapter.
type ReceiveInput struct {
	Provider  string
	Body      []byte
	Signature string
}

// ReceiveResult reports the identity of the stored (or previously stored) event.
type ReceiveResult struct {
	Duplicate bool
	EventID   string
	TraceID   string
}

// Receive runs the ingestion use case:
//
//  1. resolve provider, verify HMAC signature;
//  2. extract provider event ID + event type from the payload;
//  3. build the event (fresh UUID, trace ID, root span ID, SHA-256 payload hash) and one
//     pending task per configured target;
//  4. persist event + tasks atomically through the EventIngestor port;
//  5. for a newly created event only, emit the root span to the Tracer port.
//
// Errors: ErrUnknownProvider, ErrInvalidSignature, ErrInvalidPayload, ErrHashConflict,
// or a wrapped infrastructure error.
func (s *ReceiverService) Receive(ctx context.Context, in ReceiveInput) (ReceiveResult, error) {
	provider, err := domain.ParseProvider(in.Provider)
	if err != nil {
		return ReceiveResult{}, err
	}
	if !domain.VerifySignature(provider, in.Body, in.Signature, s.cfg.WebhookSecret) {
		return ReceiveResult{}, domain.ErrInvalidSignature
	}
	parsed, err := domain.ExtractEvent(provider, in.Body)
	if err != nil {
		return ReceiveResult{}, err
	}

	start := s.clock.Now().UTC()
	payload := append(json.RawMessage(nil), in.Body...)
	event := domain.WebhookEvent{
		ID:              s.ids.NewUUID(),
		Provider:        provider,
		ProviderEventID: parsed.ProviderEventID,
		EventType:       parsed.EventType,
		Payload:         payload,
		PayloadHash:     domain.PayloadHash(in.Body),
		TraceID:         s.ids.NewTraceID(),
		RootSpanID:      s.ids.NewSpanID(),
		ReceivedAt:      start,
	}
	tasks := make([]domain.DeliveryTask, 0, len(s.cfg.Targets))
	for _, target := range s.cfg.Targets {
		tasks = append(tasks, domain.NewPendingTask(s.ids.NewUUID(), event.ID, target, start, s.cfg.MaxAttempts))
	}

	outcome, err := s.repo.Ingest(ctx, event, tasks)
	if err != nil {
		return ReceiveResult{}, fmt.Errorf("ingest webhook event: %w", err)
	}

	switch outcome.Result {
	case domain.IngestCreated:
		s.metrics.ObserveIngest(string(provider), domain.IngestCreated)
		end := s.clock.Now().UTC()
		if end.Before(start) {
			end = start
		}
		s.tracer.Record(domain.Span{
			TraceID:   event.TraceID,
			SpanID:    event.RootSpanID,
			Service:   domain.ServiceWebhookAPI,
			Operation: "webhook.receive",
			StartTime: start,
			EndTime:   end,
			Status:    domain.SpanStatusOK,
			Tags: map[string]string{
				"provider":       string(provider),
				"event.type":     event.EventType,
				"event.id":       event.ProviderEventID,
				"fanout.targets": strconv.Itoa(len(tasks)),
			},
		})
		return ReceiveResult{EventID: event.ID, TraceID: event.TraceID}, nil

	case domain.IngestDuplicate:
		s.metrics.ObserveIngest(string(provider), domain.IngestDuplicate)
		// No new span: the original trace already has a root span for this event.
		return ReceiveResult{Duplicate: true, EventID: outcome.Event.ID, TraceID: outcome.Event.TraceID}, nil

	case domain.IngestHashConflict:
		s.metrics.ObserveIngest(string(provider), domain.IngestHashConflict)
		return ReceiveResult{}, domain.ErrHashConflict

	default:
		return ReceiveResult{}, fmt.Errorf("ingest webhook event: unexpected result %d", outcome.Result)
	}
}

// MaxAttempts returns the configured retry budget (useful for diagnostics).
func (s *ReceiverService) MaxAttempts() int { return s.cfg.MaxAttempts }
