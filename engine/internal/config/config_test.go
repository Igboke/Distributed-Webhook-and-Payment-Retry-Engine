package config

import (
	"strings"
	"testing"
	"time"
)

// setEnv clears every environment variable the loaders read, then applies overrides.
func setEnv(t *testing.T, overrides map[string]string) {
	t.Helper()
	keys := []string{
		"HTTP_ADDR", "METRICS_ADDR", "DATABASE_URL", "DB_MAX_CONNS", "WEBHOOK_SECRET", "TRACED_URL",
		"TRACED_API_KEY", "ORDERS_TARGET_URL", "LEDGER_TARGET_URL", "TARGET_HTTP_TIMEOUT",
		"MAX_ATTEMPTS", "SHUTDOWN_TIMEOUT", "WORKER_ID", "WORKER_BATCH_SIZE",
		"WORKER_POLL_INTERVAL", "WORKER_LEASE", "WORKER_TASK_TIMEOUT",
		"CIRCUIT_FAILURE_THRESHOLD", "CIRCUIT_COOLDOWN",
	}
	for _, k := range keys {
		t.Setenv(k, "")
	}
	for k, v := range overrides {
		t.Setenv(k, v)
	}
}

func baseAPIEnv() map[string]string {
	return map[string]string{
		"DATABASE_URL":   "postgres://user:pass@webhook-db:5432/webhooks?sslmode=disable",
		"WEBHOOK_SECRET": "whsec_test",
		"TRACED_URL":     "http://api:8080",
	}
}

func TestLoadAPIDefaults(t *testing.T) {
	setEnv(t, baseAPIEnv())
	cfg, err := LoadAPI()
	if err != nil {
		t.Fatalf("LoadAPI: %v", err)
	}
	if cfg.HTTPAddr != ":8080" || cfg.DBMaxConns != 10 || cfg.MaxAttempts != 5 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if cfg.OrdersTargetURL != DefaultOrdersTargetURL || cfg.LedgerTargetURL != DefaultLedgerTargetURL {
		t.Fatalf("default target URLs wrong: %s / %s", cfg.OrdersTargetURL, cfg.LedgerTargetURL)
	}
	if cfg.TargetHTTPTimeout != 5*time.Second || cfg.ShutdownTimeout != 10*time.Second {
		t.Fatalf("default timeouts wrong: %v / %v", cfg.TargetHTTPTimeout, cfg.ShutdownTimeout)
	}
	if cfg.TracedAPIKey != "" {
		t.Fatalf("TRACED_API_KEY default = %q, want empty", cfg.TracedAPIKey)
	}
	if cfg.MetricsAddr != DefaultMetricsAddr {
		t.Fatalf("METRICS_ADDR default = %q, want %q", cfg.MetricsAddr, DefaultMetricsAddr)
	}
}

func TestLoadAPIMissingRequired(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(map[string]string)
		wantSub string
	}{
		{"missing database url", func(m map[string]string) { delete(m, "DATABASE_URL") }, "DATABASE_URL is required"},
		{"missing webhook secret", func(m map[string]string) { delete(m, "WEBHOOK_SECRET") }, "WEBHOOK_SECRET is required"},
		{"missing traced url", func(m map[string]string) { delete(m, "TRACED_URL") }, "TRACED_URL is required"},
		{"bad traced url", func(m map[string]string) { m["TRACED_URL"] = "api:8080" }, "TRACED_URL must be an absolute"},
		{"bad orders url", func(m map[string]string) { m["ORDERS_TARGET_URL"] = "ftp://orders/x" }, "ORDERS_TARGET_URL must be an absolute"},
		{"bad duration", func(m map[string]string) { m["TARGET_HTTP_TIMEOUT"] = "soon" }, "TARGET_HTTP_TIMEOUT must be a duration"},
		{"zero timeout", func(m map[string]string) { m["TARGET_HTTP_TIMEOUT"] = "0s" }, "TARGET_HTTP_TIMEOUT must be positive"},
		{"bad max attempts", func(m map[string]string) { m["MAX_ATTEMPTS"] = "0" }, "MAX_ATTEMPTS must be at least 1"},
		{"bad max attempts text", func(m map[string]string) { m["MAX_ATTEMPTS"] = "five" }, "MAX_ATTEMPTS must be an integer"},
		{"bad db conns", func(m map[string]string) { m["DB_MAX_CONNS"] = "0" }, "DB_MAX_CONNS must be at least 1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := baseAPIEnv()
			tc.mutate(env)
			setEnv(t, env)
			_, err := LoadAPI()
			if err == nil {
				t.Fatalf("expected error containing %q", tc.wantSub)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("error = %q, want substring %q", err, tc.wantSub)
			}
		})
	}
}

func TestLoadAPIMultipleProblemsReportedTogether(t *testing.T) {
	setEnv(t, map[string]string{"HTTP_ADDR": ""})
	_, err := LoadAPI()
	if err == nil {
		t.Fatal("expected error")
	}
	for _, want := range []string{"DATABASE_URL is required", "WEBHOOK_SECRET is required", "TRACED_URL is required"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q missing %q", err, want)
		}
	}
}

func TestLoadAPIOverrides(t *testing.T) {
	env := baseAPIEnv()
	env["HTTP_ADDR"] = "127.0.0.1:9090"
	env["TRACED_API_KEY"] = "trc_key"
	env["ORDERS_TARGET_URL"] = "http://orders:9999/fulfill"
	env["TARGET_HTTP_TIMEOUT"] = "1500ms"
	env["MAX_ATTEMPTS"] = "3"
	env["SHUTDOWN_TIMEOUT"] = "3s"
	env["DB_MAX_CONNS"] = "7"
	setEnv(t, env)
	cfg, err := LoadAPI()
	if err != nil {
		t.Fatalf("LoadAPI: %v", err)
	}
	if cfg.HTTPAddr != "127.0.0.1:9090" || cfg.TracedAPIKey != "trc_key" || cfg.OrdersTargetURL != "http://orders:9999/fulfill" {
		t.Fatalf("overrides not applied: %+v", cfg)
	}
	if cfg.TargetHTTPTimeout != 1500*time.Millisecond || cfg.MaxAttempts != 3 || cfg.ShutdownTimeout != 3*time.Second || cfg.DBMaxConns != 7 {
		t.Fatalf("numeric overrides not applied: %+v", cfg)
	}
}

func baseWorkerEnv() map[string]string {
	return map[string]string{
		"DATABASE_URL": "postgres://user:pass@webhook-db:5432/webhooks?sslmode=disable",
		"TRACED_URL":   "http://api:8080",
		"WORKER_ID":    "worker-test-1",
	}
}

func TestLoadWorkerDefaults(t *testing.T) {
	setEnv(t, baseWorkerEnv())
	cfg, err := LoadWorker()
	if err != nil {
		t.Fatalf("LoadWorker: %v", err)
	}
	if cfg.WorkerID != "worker-test-1" || cfg.BatchSize != 10 || cfg.PollInterval != 500*time.Millisecond {
		t.Fatalf("unexpected worker defaults: %+v", cfg)
	}
	if cfg.Lease != 30*time.Second || cfg.TaskTimeout != 20*time.Second || cfg.TargetHTTPTimeout != 5*time.Second {
		t.Fatalf("unexpected worker timing defaults: %+v", cfg)
	}
	if cfg.CircuitFailureThreshold != 5 || cfg.CircuitCooldown != 10*time.Second {
		t.Fatalf("unexpected circuit breaker defaults: threshold=%d cooldown=%v", cfg.CircuitFailureThreshold, cfg.CircuitCooldown)
	}
	if cfg.MetricsAddr != DefaultMetricsAddr {
		t.Fatalf("METRICS_ADDR default = %q, want %q", cfg.MetricsAddr, DefaultMetricsAddr)
	}
}

func TestLoadWorkerTimingInvariant(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(map[string]string)
		wantSub string
	}{
		{"http timeout equals task timeout", func(m map[string]string) { m["TARGET_HTTP_TIMEOUT"] = "20s" }, "TARGET_HTTP_TIMEOUT must be shorter than WORKER_TASK_TIMEOUT"},
		{"http timeout above task timeout", func(m map[string]string) { m["TARGET_HTTP_TIMEOUT"] = "25s" }, "TARGET_HTTP_TIMEOUT must be shorter than WORKER_TASK_TIMEOUT"},
		{"task timeout equals lease", func(m map[string]string) { m["WORKER_TASK_TIMEOUT"] = "30s" }, "WORKER_TASK_TIMEOUT must be shorter than WORKER_LEASE"},
		{"task timeout above lease", func(m map[string]string) { m["WORKER_TASK_TIMEOUT"] = "45s" }, "WORKER_TASK_TIMEOUT must be shorter than WORKER_LEASE"},
		{"lease too small", func(m map[string]string) { m["WORKER_LEASE"] = "100ms"; m["WORKER_TASK_TIMEOUT"] = "50ms" }, "TARGET_HTTP_TIMEOUT must be shorter than WORKER_TASK_TIMEOUT"},
		{"batch too large", func(m map[string]string) { m["WORKER_BATCH_SIZE"] = "11" }, "WORKER_BATCH_SIZE must be between 1 and 10"},
		{"batch zero", func(m map[string]string) { m["WORKER_BATCH_SIZE"] = "0" }, "WORKER_BATCH_SIZE must be between 1 and 10"},
		{"poll zero", func(m map[string]string) { m["WORKER_POLL_INTERVAL"] = "0s" }, "WORKER_POLL_INTERVAL must be positive"},
		{"bad trace url", func(m map[string]string) { m["TRACED_URL"] = "not a url" }, "TRACED_URL must be an absolute"},
		{"missing database", func(m map[string]string) { delete(m, "DATABASE_URL") }, "DATABASE_URL is required"},
		{"circuit threshold zero", func(m map[string]string) { m["CIRCUIT_FAILURE_THRESHOLD"] = "0" }, "CIRCUIT_FAILURE_THRESHOLD must be at least 1"},
		{"circuit cooldown zero", func(m map[string]string) { m["CIRCUIT_COOLDOWN"] = "0s" }, "CIRCUIT_COOLDOWN must be positive"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := baseWorkerEnv()
			tc.mutate(env)
			setEnv(t, env)
			_, err := LoadWorker()
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("error = %v, want substring %q", err, tc.wantSub)
			}
		})
	}

	// A configuration strictly satisfying HTTP < Task < Lease is accepted.
	setEnv(t, map[string]string{
		"DATABASE_URL":        "postgres://x@db/db",
		"TRACED_URL":          "http://api:8080",
		"WORKER_ID":           "w1",
		"TARGET_HTTP_TIMEOUT": "2s",
		"WORKER_TASK_TIMEOUT": "5s",
		"WORKER_LEASE":        "10s",
	})
	if _, err := LoadWorker(); err != nil {
		t.Fatalf("valid timing invariant rejected: %v", err)
	}
}

func TestLoadWorkerIDFallsBackToHostname(t *testing.T) {
	env := baseWorkerEnv()
	delete(env, "WORKER_ID")
	setEnv(t, env)
	cfg, err := LoadWorker()
	if err != nil {
		t.Fatalf("LoadWorker: %v", err)
	}
	if cfg.WorkerID == "" {
		t.Fatal("expected hostname fallback for WORKER_ID")
	}
}

func TestLoadMigrate(t *testing.T) {
	setEnv(t, map[string]string{})
	if _, err := LoadMigrate(); err == nil || !strings.Contains(err.Error(), "DATABASE_URL is required") {
		t.Fatalf("error = %v, want DATABASE_URL required", err)
	}
	setEnv(t, map[string]string{"DATABASE_URL": "postgres://x@db/db"})
	cfg, err := LoadMigrate()
	if err != nil {
		t.Fatalf("LoadMigrate: %v", err)
	}
	if cfg.DBMaxConns != DefaultDBMaxConns {
		t.Fatalf("DBMaxConns = %d, want %d", cfg.DBMaxConns, DefaultDBMaxConns)
	}
}
