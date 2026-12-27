// Package config parses environment variables into typed, validated configuration for
// each engine subcommand. All validation happens here, before any connection is opened,
// so a misconfigured process fails fast with an actionable error message.
package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Defaults shared by public env vars. They match docs/init_doc.md and .env.example.
const (
	DefaultHTTPAddr          = ":8080"
	DefaultMetricsAddr       = ":9091"
	DefaultDBMaxConns        = 10
	DefaultTargetHTTPTimeout = 5 * time.Second
	DefaultMaxAttempts       = 5
	DefaultShutdownTimeout   = 10 * time.Second

	DefaultCircuitFailureThreshold = 5
	DefaultCircuitCooldown         = 10 * time.Second

	DefaultOrdersTargetURL = "http://orders-service:8000/fulfill-order"
	DefaultLedgerTargetURL = "http://ledger-service:8000/credit-wallet"

	DefaultWorkerBatchSize    = 10
	DefaultWorkerPollInterval = 500 * time.Millisecond
	DefaultWorkerLease        = 30 * time.Second
	DefaultWorkerTaskTimeout  = 20 * time.Second

	// MaxWorkerBatchSize is the brief's claim limit: a worker claims at most 10 due tasks
	// per batch. The lease/TaskTimeout invariant depends on bounding batch work.
	MaxWorkerBatchSize = 10
)

// API holds the validated configuration of the `api` subcommand.
type API struct {
	HTTPAddr          string
	MetricsAddr       string
	DatabaseURL       string
	DBMaxConns        int32
	WebhookSecret     string
	TracedURL         string
	TracedAPIKey      string
	OrdersTargetURL   string
	LedgerTargetURL   string
	TargetHTTPTimeout time.Duration
	MaxAttempts       int
	ShutdownTimeout   time.Duration
}

// Worker holds the validated configuration of the `worker` subcommand.
type Worker struct {
	DatabaseURL             string
	DBMaxConns              int32
	WorkerID                string
	MetricsAddr             string
	TracedURL               string
	TracedAPIKey            string
	BatchSize               int
	PollInterval            time.Duration
	Lease                   time.Duration
	TaskTimeout             time.Duration
	TargetHTTPTimeout       time.Duration
	CircuitFailureThreshold int
	CircuitCooldown         time.Duration
}

// Migrate holds the validated configuration of the `migrate` subcommand.
type Migrate struct {
	DatabaseURL string
	DBMaxConns  int32
}

// LoadAPI reads and validates the environment for the `api` subcommand.
func LoadAPI() (API, error) {
	var problems []string
	cfg := API{
		HTTPAddr:          envString("HTTP_ADDR", DefaultHTTPAddr),
		MetricsAddr:       envString("METRICS_ADDR", DefaultMetricsAddr),
		DatabaseURL:       strings.TrimSpace(os.Getenv("DATABASE_URL")),
		WebhookSecret:     os.Getenv("WEBHOOK_SECRET"),
		TracedURL:         strings.TrimSpace(os.Getenv("TRACED_URL")),
		TracedAPIKey:      strings.TrimSpace(os.Getenv("TRACED_API_KEY")),
		OrdersTargetURL:   envString("ORDERS_TARGET_URL", DefaultOrdersTargetURL),
		LedgerTargetURL:   envString("LEDGER_TARGET_URL", DefaultLedgerTargetURL),
		DBMaxConns:        int32(envInt("DB_MAX_CONNS", DefaultDBMaxConns, &problems)),
		TargetHTTPTimeout: envDuration("TARGET_HTTP_TIMEOUT", DefaultTargetHTTPTimeout, &problems),
		MaxAttempts:       envInt("MAX_ATTEMPTS", DefaultMaxAttempts, &problems),
		ShutdownTimeout:   envDuration("SHUTDOWN_TIMEOUT", DefaultShutdownTimeout, &problems),
	}

	if cfg.HTTPAddr == "" {
		problems = append(problems, "HTTP_ADDR must not be empty")
	}
	if cfg.DatabaseURL == "" {
		problems = append(problems, "DATABASE_URL is required")
	}
	if cfg.WebhookSecret == "" {
		problems = append(problems, "WEBHOOK_SECRET is required")
	}
	checkURL("TRACED_URL", cfg.TracedURL, &problems)
	checkURL("ORDERS_TARGET_URL", cfg.OrdersTargetURL, &problems)
	checkURL("LEDGER_TARGET_URL", cfg.LedgerTargetURL, &problems)
	if cfg.TargetHTTPTimeout <= 0 {
		problems = append(problems, "TARGET_HTTP_TIMEOUT must be positive")
	}
	if cfg.MaxAttempts < 1 {
		problems = append(problems, "MAX_ATTEMPTS must be at least 1")
	}
	if cfg.ShutdownTimeout <= 0 {
		problems = append(problems, "SHUTDOWN_TIMEOUT must be positive")
	}
	if cfg.DBMaxConns < 1 {
		problems = append(problems, "DB_MAX_CONNS must be at least 1")
	}
	if len(problems) > 0 {
		return API{}, invalid("api", problems)
	}
	return cfg, nil
}

// LoadWorker reads and validates the environment for the `worker` subcommand.
func LoadWorker() (Worker, error) {
	var problems []string
	cfg := Worker{
		DatabaseURL:             strings.TrimSpace(os.Getenv("DATABASE_URL")),
		DBMaxConns:              int32(envInt("DB_MAX_CONNS", DefaultDBMaxConns, &problems)),
		WorkerID:                workerID(),
		MetricsAddr:             envString("METRICS_ADDR", DefaultMetricsAddr),
		TracedURL:               strings.TrimSpace(os.Getenv("TRACED_URL")),
		TracedAPIKey:            strings.TrimSpace(os.Getenv("TRACED_API_KEY")),
		BatchSize:               envInt("WORKER_BATCH_SIZE", DefaultWorkerBatchSize, &problems),
		PollInterval:            envDuration("WORKER_POLL_INTERVAL", DefaultWorkerPollInterval, &problems),
		Lease:                   envDuration("WORKER_LEASE", DefaultWorkerLease, &problems),
		TaskTimeout:             envDuration("WORKER_TASK_TIMEOUT", DefaultWorkerTaskTimeout, &problems),
		TargetHTTPTimeout:       envDuration("TARGET_HTTP_TIMEOUT", DefaultTargetHTTPTimeout, &problems),
		CircuitFailureThreshold: envInt("CIRCUIT_FAILURE_THRESHOLD", DefaultCircuitFailureThreshold, &problems),
		CircuitCooldown:         envDuration("CIRCUIT_COOLDOWN", DefaultCircuitCooldown, &problems),
	}

	if cfg.DatabaseURL == "" {
		problems = append(problems, "DATABASE_URL is required")
	}
	if cfg.WorkerID == "" {
		problems = append(problems, "WORKER_ID must not be empty")
	}
	checkURL("TRACED_URL", cfg.TracedURL, &problems)
	if cfg.DBMaxConns < 1 {
		problems = append(problems, "DB_MAX_CONNS must be at least 1")
	}
	if cfg.BatchSize < 1 || cfg.BatchSize > MaxWorkerBatchSize {
		problems = append(problems, fmt.Sprintf("WORKER_BATCH_SIZE must be between 1 and %d", MaxWorkerBatchSize))
	}
	if cfg.PollInterval <= 0 {
		problems = append(problems, "WORKER_POLL_INTERVAL must be positive")
	}
	if cfg.Lease <= 0 {
		problems = append(problems, "WORKER_LEASE must be positive")
	}
	if cfg.TaskTimeout <= 0 {
		problems = append(problems, "WORKER_TASK_TIMEOUT must be positive")
	}
	if cfg.TargetHTTPTimeout <= 0 {
		problems = append(problems, "TARGET_HTTP_TIMEOUT must be positive")
	}
	if cfg.CircuitFailureThreshold < 1 {
		problems = append(problems, "CIRCUIT_FAILURE_THRESHOLD must be at least 1")
	}
	if cfg.CircuitCooldown <= 0 {
		problems = append(problems, "CIRCUIT_COOLDOWN must be positive")
	}
	// The central timing invariant: one HTTP attempt must finish well inside the task
	// timeout, and the whole task (delivery + record) must finish inside the lease, so a
	// live worker is never reclaimed and no duplicate delivery happens.
	if cfg.TargetHTTPTimeout >= cfg.TaskTimeout {
		problems = append(problems, "TARGET_HTTP_TIMEOUT must be shorter than WORKER_TASK_TIMEOUT")
	}
	if cfg.TaskTimeout >= cfg.Lease {
		problems = append(problems, "WORKER_TASK_TIMEOUT must be shorter than WORKER_LEASE")
	}
	if len(problems) > 0 {
		return Worker{}, invalid("worker", problems)
	}
	return cfg, nil
}

// LoadMigrate reads and validates the environment for the `migrate` subcommand.
func LoadMigrate() (Migrate, error) {
	var problems []string
	cfg := Migrate{
		DatabaseURL: strings.TrimSpace(os.Getenv("DATABASE_URL")),
		DBMaxConns:  int32(envInt("DB_MAX_CONNS", DefaultDBMaxConns, &problems)),
	}
	if cfg.DatabaseURL == "" {
		problems = append(problems, "DATABASE_URL is required")
	}
	if cfg.DBMaxConns < 1 {
		problems = append(problems, "DB_MAX_CONNS must be at least 1")
	}
	if len(problems) > 0 {
		return Migrate{}, invalid("migrate", problems)
	}
	return cfg, nil
}

// ---- helpers ----------------------------------------------------------------------

func invalid(command string, problems []string) error {
	return fmt.Errorf("invalid %s configuration: %s", command, strings.Join(problems, "; "))
}

func envString(name, fallback string) string {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return fallback
	}
	return v
}

func envInt(name string, fallback int, problems *[]string) int {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		*problems = append(*problems, fmt.Sprintf("%s must be an integer (got %q)", name, raw))
		return fallback
	}
	return n
}

func envDuration(name string, fallback time.Duration, problems *[]string) time.Duration {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		*problems = append(*problems, fmt.Sprintf("%s must be a duration such as 5s or 500ms (got %q)", name, raw))
		return fallback
	}
	return d
}

// workerID returns WORKER_ID, or the hostname (in Compose this is the container ID,
// which is exactly the identity the brief asks delivery_attempts.worker_id to record).
func workerID() string {
	if v := strings.TrimSpace(os.Getenv("WORKER_ID")); v != "" {
		return v
	}
	host, err := os.Hostname()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(host)
}

func checkURL(name, raw string, problems *[]string) {
	if raw == "" {
		*problems = append(*problems, name+" is required")
		return
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		*problems = append(*problems, fmt.Sprintf("%s must be an absolute http(s) URL (got %q)", name, raw))
	}
}

// ErrNoConfig is unused by the loaders but kept as a sentinel for callers that want to
// distinguish configuration problems with errors.Is in tests.
var ErrNoConfig = errors.New("configuration error")

// IsConfigError reports whether err was produced by a config loader.
func IsConfigError(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), "invalid ") && strings.Contains(err.Error(), " configuration: ")
}
