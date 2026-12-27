// Package httpapi is the driving HTTP adapter: routes, middleware, DTOs, and mapping
// from domain errors to HTTP status codes. It knows nothing about SQL or providers
// beyond the signature header names; all decisions live in the app services.
package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"webhook-engine/internal/app"
	"webhook-engine/internal/domain"
)

const (
	DefaultMaxBodyBytes    = 1 << 20 // 1 MiB: largest webhook we accept
	maxReplayBodyBytes     = 64 << 10
	defaultReadyTimeout    = 2 * time.Second
	maxErrorBodyReadDetail = 256
)

// The handler depends on narrow interfaces owned by this package, each satisfied by the
// corresponding app service. Tests inject tiny fakes; production wires the real services.
type (
	Receiver interface {
		Receive(ctx context.Context, in app.ReceiveInput) (app.ReceiveResult, error)
	}
	Replayer interface {
		Replay(ctx context.Context, taskID string, expectedVersion int) (domain.DeliveryTask, error)
	}
	Inspector interface {
		List(ctx context.Context, limit int) ([]domain.EventWithTasks, error)
		Get(ctx context.Context, eventID string) (domain.EventDetails, error)
	}
	Readiness interface {
		Ping(ctx context.Context) error
	}
	// Metrics is optional so unit tests can omit Prometheus instrumentation.
	Metrics interface {
		ObserveHTTPRequest(method, route string, status int, duration time.Duration)
	}
)

// Deps are the handler's collaborators.
type Deps struct {
	Receiver  Receiver
	Replayer  Replayer
	Inspector Inspector
	Readiness Readiness
	Metrics   Metrics
	Logger    *slog.Logger
}

// Config carries optional HTTP-edge limits.
type Config struct {
	MaxBodyBytes int64
	ReadyTimeout time.Duration
}

// Handler serves every HTTP route of the engine.
type Handler struct {
	receiver     Receiver
	replayer     Replayer
	inspector    Inspector
	readiness    Readiness
	metrics      Metrics
	logger       *slog.Logger
	maxBodyBytes int64
	readyTimeout time.Duration
}

// New validates dependencies and constructs the handler.
func New(deps Deps, cfg Config) (*Handler, error) {
	switch {
	case deps.Receiver == nil:
		return nil, errors.New("httpapi: receiver is required")
	case deps.Replayer == nil:
		return nil, errors.New("httpapi: replayer is required")
	case deps.Inspector == nil:
		return nil, errors.New("httpapi: inspector is required")
	case deps.Readiness == nil:
		return nil, errors.New("httpapi: readiness checker is required")
	case deps.Logger == nil:
		return nil, errors.New("httpapi: logger is required")
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = DefaultMaxBodyBytes
	}
	if cfg.ReadyTimeout <= 0 {
		cfg.ReadyTimeout = defaultReadyTimeout
	}
	return &Handler{
		receiver:     deps.Receiver,
		replayer:     deps.Replayer,
		inspector:    deps.Inspector,
		readiness:    deps.Readiness,
		metrics:      deps.Metrics,
		logger:       deps.Logger,
		maxBodyBytes: cfg.MaxBodyBytes,
		readyTimeout: cfg.ReadyTimeout,
	}, nil
}

// Routes builds the HTTP handler chain: logging → recover → security headers → mux.
func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()

	// Method-specific routes (Go 1.22+ ServeMux patterns).
	mux.HandleFunc("POST /webhooks/{provider}", h.receiveWebhook)
	mux.HandleFunc("GET /health", h.health)
	mux.HandleFunc("GET /ready", h.ready)
	mux.HandleFunc("GET /api/events", h.listEvents)
	mux.HandleFunc("GET /api/events/{id}", h.getEvent)
	mux.HandleFunc("POST /api/tasks/{task_id}/replay", h.replayTask)
	mux.HandleFunc("GET /openapi.yaml", h.openapiSpec)

	// Method-less twins turn the mux's built-in plain-text 405 into our JSON contract.
	mux.HandleFunc("/webhooks/{provider}", h.methodNotAllowed)
	mux.HandleFunc("/health", h.methodNotAllowed)
	mux.HandleFunc("/ready", h.methodNotAllowed)
	mux.HandleFunc("/api/events", h.methodNotAllowed)
	mux.HandleFunc("/api/events/{id}", h.methodNotAllowed)
	mux.HandleFunc("/api/tasks/{task_id}/replay", h.methodNotAllowed)
	mux.HandleFunc("/openapi.yaml", h.methodNotAllowed)

	// Catch-all: unknown paths get a JSON 404 instead of the mux's text body.
	mux.HandleFunc("/", h.notFound)

	var handler http.Handler = mux
	handler = securityHeaders(handler)
	handler = h.recoverPanics(handler)
	handler = h.logRequests(handler)
	return handler
}

// ---- webhook ingestion ------------------------------------------------------------

func (h *Handler) receiveWebhook(w http.ResponseWriter, r *http.Request) {
	provider := strings.ToLower(strings.TrimSpace(r.PathValue("provider")))
	// Pick the header by provider; unknown providers still flow through the service so
	// the error mapping (404 unknown provider) stays in one place.
	headerName := "X-Paystack-Signature"
	if provider == string(domain.ProviderStripe) {
		headerName = "X-Signature"
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, h.maxBodyBytes))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "failed to read request body")
		return
	}

	result, err := h.receiver.Receive(r.Context(), app.ReceiveInput{
		Provider:  provider,
		Body:      body,
		Signature: r.Header.Get(headerName),
	})
	if err != nil {
		h.writeDomainError(w, r, err)
		return
	}
	if result.Duplicate {
		writeJSON(w, http.StatusOK, map[string]string{
			"status":   "duplicate_ignored",
			"event_id": result.EventID,
			"trace_id": result.TraceID,
		})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{
		"event_id": result.EventID,
		"trace_id": result.TraceID,
	})
}

// ---- health & readiness -----------------------------------------------------------

func (h *Handler) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), h.readyTimeout)
	defer cancel()
	if err := h.readiness.Ping(ctx); err != nil {
		h.logger.Warn("readiness probe failed", "error", err)
		writeError(w, http.StatusServiceUnavailable, "not ready")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

// ---- inspection -------------------------------------------------------------------

func (h *Handler) listEvents(w http.ResponseWriter, r *http.Request) {
	limit := 0
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			writeError(w, http.StatusBadRequest, "invalid limit")
			return
		}
		limit = n
	}
	events, err := h.inspector.List(r.Context(), limit)
	if err != nil {
		h.writeDomainError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": toEventWithTasksDTOs(events)})
}

func (h *Handler) getEvent(w http.ResponseWriter, r *http.Request) {
	details, err := h.inspector.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		h.writeDomainError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"event":             toEventDTO(details.Event),
		"delivery_tasks":    toTaskDTOs(details.Tasks),
		"delivery_attempts": toAttemptDTOs(details.Attempts),
	})
}

type replayRequest struct {
	Version int `json:"version"`
}

func (h *Handler) replayTask(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxReplayBodyBytes))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "failed to read request body")
		return
	}
	var req replayRequest
	dec := json.NewDecoder(bytes.NewReader(body))
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}

	task, err := h.replayer.Replay(r.Context(), r.PathValue("task_id"), req.Version)
	if err != nil {
		h.writeDomainError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"task": toTaskDTO(task)})
}

// ---- routing fallbacks ------------------------------------------------------------

func (h *Handler) methodNotAllowed(w http.ResponseWriter, _ *http.Request) {
	writeError(w, http.StatusMethodNotAllowed, "method not allowed")
}

func (h *Handler) notFound(w http.ResponseWriter, _ *http.Request) {
	writeError(w, http.StatusNotFound, "not found")
}

// ---- error mapping & JSON writer --------------------------------------------------

// writeDomainError maps domain errors to the HTTP contract and logs unexpected errors.
func (h *Handler) writeDomainError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, domain.ErrUnknownProvider):
		writeError(w, http.StatusNotFound, "unknown provider")
	case errors.Is(err, domain.ErrInvalidSignature):
		writeError(w, http.StatusUnauthorized, "invalid signature")
	case errors.Is(err, domain.ErrInvalidPayload):
		writeError(w, http.StatusBadRequest, "invalid payload")
	case errors.Is(err, domain.ErrHashConflict):
		writeError(w, http.StatusUnprocessableEntity, "idempotency key reused with different payload")
	case errors.Is(err, domain.ErrInvalidID):
		writeError(w, http.StatusBadRequest, "invalid id")
	case errors.Is(err, domain.ErrInvalidVersion):
		writeError(w, http.StatusBadRequest, "invalid version")
	case errors.Is(err, domain.ErrEventNotFound):
		writeError(w, http.StatusNotFound, "event not found")
	case errors.Is(err, domain.ErrTaskNotFound):
		writeError(w, http.StatusNotFound, "task not found")
	case errors.Is(err, domain.ErrVersionConflict):
		writeError(w, http.StatusConflict, "version conflict")
	default:
		h.logger.Error("unhandled error while serving request",
			"method", r.Method,
			"path", r.URL.Path,
			"error", err,
		)
		writeError(w, http.StatusInternalServerError, "internal server error")
	}
}

func writeError(w http.ResponseWriter, status int, message string) {
	if len(message) > maxErrorBodyReadDetail {
		message = message[:maxErrorBodyReadDetail]
	}
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		// Only reachable if a DTO is malformed; never leak the marshal error.
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"internal server error"}`))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}
