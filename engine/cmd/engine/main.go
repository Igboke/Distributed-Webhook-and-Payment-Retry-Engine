// Command engine is the single binary for the webhook engine. It supports four
// subcommands:
//
//	api         run the HTTP API (ingestion, health, inspection, replay)
//	worker      run the retry dispatcher (one process per replica)
//	migrate     apply embedded forward-only database migrations, then exit
//	healthcheck probe a URL and exit 0 on 2xx / 1 otherwise (used by Docker HEALTHCHECK)
//
// This file is the composition root: the only place that constructs concrete adapters
// and injects them into the application services. Nothing else knows which database,
// tracer, or clock implementation is in use.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"webhook-engine/internal/adapters/httpapi"
	"webhook-engine/internal/adapters/httpdelivery"
	"webhook-engine/internal/adapters/metrics"
	"webhook-engine/internal/adapters/postgres"
	"webhook-engine/internal/adapters/system"
	"webhook-engine/internal/adapters/traced"
	"webhook-engine/internal/app"
	"webhook-engine/internal/config"
	"webhook-engine/internal/domain"
)

const (
	defaultHealthcheckURL = "http://127.0.0.1:8080/ready"
	tracerFlushTimeout    = 5 * time.Second
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	command := os.Args[1]
	args := os.Args[2:]

	var err error
	switch command {
	case "api":
		err = runAPI(args)
	case "worker":
		err = runWorker(args)
	case "migrate":
		err = runMigrate(args)
	case "healthcheck":
		os.Exit(runHealthcheck(args))
	case "help", "-h", "--help":
		usage()
		return
	default:
		fmt.Fprintf(os.Stderr, "engine: unknown subcommand %q\n\n", command)
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "engine %s: %v\n", command, err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `Usage: engine <command> [args]

Commands:
  api          Serve webhooks and the inspection/replay API
  worker       Poll for due delivery tasks and deliver them
  migrate      Apply embedded database migrations and exit
  healthcheck  Probe a URL for 2xx (default $HEALTHCHECK_URL or `+defaultHealthcheckURL+`)
`)
}

// ---- subcommands ------------------------------------------------------------------

func runAPI(args []string) error {
	if len(args) > 0 {
		return fmt.Errorf("api takes no arguments")
	}
	logger := newLogger("webhook-api")
	cfg, err := config.LoadAPI()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := postgres.NewPool(ctx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		return err
	}
	defer pool.Close()

	repo, err := postgres.NewRepository(pool)
	if err != nil {
		return err
	}

	tracer, err := traced.New(traced.Config{
		Endpoint: cfg.TracedURL,
		APIKey:   cfg.TracedAPIKey,
		Logger:   logger,
	})
	if err != nil {
		return err
	}
	defer closeTracer(tracer, logger)

	promMetrics := metrics.New("webhook-api")
	promMetrics.RegisterQueueStats(repo)
	promMetrics.RegisterTracedDropped(tracer.Dropped)
	go func() {
		if err := metrics.Serve(ctx, cfg.MetricsAddr, promMetrics.Handler(), logger); err != nil {
			logger.Error("metrics server failed", "error", err)
		}
	}()

	clock := system.Clock{}
	ids := system.IDs{}

	receiver, err := app.NewReceiverService(repo, tracer, promMetrics, clock, ids, app.ReceiverConfig{
		WebhookSecret: cfg.WebhookSecret,
		Targets: []domain.DeliveryTarget{
			{Name: "orders-service", URL: cfg.OrdersTargetURL},
			{Name: "ledger-service", URL: cfg.LedgerTargetURL},
		},
		MaxAttempts: cfg.MaxAttempts,
	})
	if err != nil {
		return err
	}
	replayer, err := app.NewReplayService(repo)
	if err != nil {
		return err
	}
	inspector, err := app.NewInspectionService(repo)
	if err != nil {
		return err
	}

	handler, err := httpapi.New(httpapi.Deps{
		Receiver:  receiver,
		Replayer:  replayer,
		Inspector: inspector,
		Readiness: repo,
		Metrics:   promMetrics,
		Logger:    logger,
	}, httpapi.Config{})
	if err != nil {
		return err
	}

	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           handler.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	serveErr := make(chan error, 1)
	go func() {
		logger.Info("api listening",
			"addr", cfg.HTTPAddr,
			"metrics_addr", cfg.MetricsAddr,
			"orders_target", cfg.OrdersTargetURL,
			"ledger_target", cfg.LedgerTargetURL,
			"max_attempts", cfg.MaxAttempts,
			"target_http_timeout", cfg.TargetHTTPTimeout.String(),
		)
		serveErr <- server.ListenAndServe()
	}()

	select {
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("http server: %w", err)
		}
		return nil
	case <-ctx.Done():
		logger.Info("shutdown signal received; draining HTTP server", "timeout", cfg.ShutdownTimeout.String())
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			logger.Warn("graceful HTTP shutdown timed out; forcing close", "error", err)
			_ = server.Close()
		}
		if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("http server: %w", err)
		}
		return nil
	}
}

func runWorker(args []string) error {
	if len(args) > 0 {
		return fmt.Errorf("worker takes no arguments")
	}
	logger := newLogger("webhook-worker")
	cfg, err := config.LoadWorker()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := postgres.NewPool(ctx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		return err
	}
	defer pool.Close()

	repo, err := postgres.NewRepository(pool)
	if err != nil {
		return err
	}

	tracer, err := traced.New(traced.Config{
		Endpoint: cfg.TracedURL,
		APIKey:   cfg.TracedAPIKey,
		Logger:   logger,
	})
	if err != nil {
		return err
	}
	defer closeTracer(tracer, logger)

	deliverer, err := httpdelivery.New(cfg.TargetHTTPTimeout)
	if err != nil {
		return err
	}

	promMetrics := metrics.New("webhook-worker")
	promMetrics.RegisterQueueStats(repo)
	promMetrics.RegisterTracedDropped(tracer.Dropped)
	go func() {
		if err := metrics.Serve(ctx, cfg.MetricsAddr, promMetrics.Handler(), logger); err != nil {
			logger.Error("metrics server failed", "error", err)
		}
	}()

	worker, err := app.NewDispatcherWorker(
		repo,
		deliverer,
		tracer,
		promMetrics,
		repo,
		system.Clock{},
		system.IDs{},
		system.Jitter{},
		logger,
		app.WorkerConfig{
			WorkerID:                cfg.WorkerID,
			BatchSize:               cfg.BatchSize,
			PollInterval:            cfg.PollInterval,
			Lease:                   cfg.Lease,
			TaskTimeout:             cfg.TaskTimeout,
			CircuitFailureThreshold: cfg.CircuitFailureThreshold,
			CircuitCooldown:         cfg.CircuitCooldown,
		},
	)
	if err != nil {
		return err
	}
	return worker.Run(ctx)
}

func runMigrate(args []string) error {
	if len(args) > 0 {
		return fmt.Errorf("migrate takes no arguments")
	}
	logger := newLogger("webhook-migrate")
	cfg, err := config.LoadMigrate()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := postgres.NewPool(ctx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		return err
	}
	defer pool.Close()

	return postgres.Migrate(ctx, pool, logger)
}

// runHealthcheck probes url and returns the process exit code.
func runHealthcheck(args []string) int {
	target := strings.TrimSpace(os.Getenv("HEALTHCHECK_URL"))
	if target == "" {
		target = defaultHealthcheckURL
	}
	if len(args) > 0 && strings.TrimSpace(args[0]) != "" {
		target = args[0]
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "healthcheck: invalid URL %q: %v\n", target, err)
		return 1
	}
	resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
	if err != nil {
		fmt.Fprintf(os.Stderr, "healthcheck: %v\n", err)
		return 1
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		fmt.Fprintf(os.Stderr, "healthcheck: %s returned HTTP %d\n", target, resp.StatusCode)
		return 1
	}
	return 0
}

// ---- helpers ----------------------------------------------------------------------

func closeTracer(tracer *traced.Client, logger *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), tracerFlushTimeout)
	defer cancel()
	if err := tracer.Close(ctx); err != nil {
		logger.Warn("traced exporter did not finish flushing before deadline", "error", err)
	}
}

// newLogger builds a JSON slog logger on stdout tagged with the service name.
func newLogger(service string) *slog.Logger {
	level := slog.LevelInfo
	switch strings.ToLower(strings.TrimSpace(os.Getenv("LOG_LEVEL"))) {
	case "debug":
		level = slog.LevelDebug
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}
	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})
	return slog.New(handler).With("service", service)
}
