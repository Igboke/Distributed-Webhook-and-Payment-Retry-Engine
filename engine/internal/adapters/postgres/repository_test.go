package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"webhook-engine/internal/domain"
)

// These tests exercise the real PostgreSQL adapter (schema, constraints, transactions,
// locking). They run only when TEST_DATABASE_URL points at a disposable database; each
// test drops and recreates the public schema, so NEVER point this at anything real.
// `make test-integration` starts a throwaway postgres:16-alpine container for you.

func discardLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }

func requireDatabaseURL(t *testing.T) string {
	t.Helper()
	url := strings.TrimSpace(os.Getenv("TEST_DATABASE_URL"))
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping PostgreSQL integration tests")
	}
	return url
}

// freshPool resets the public schema and returns a pool with no migrations applied.
func freshPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := requireDatabaseURL(t)
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("connect admin pool: %v", err)
	}
	if _, err := admin.Exec(ctx, `DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public`); err != nil {
		admin.Close()
		t.Fatalf("reset schema: %v", err)
	}
	admin.Close()

	pool, err := NewPool(ctx, url, 12)
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func newTestRepo(t *testing.T) (*Repository, *pgxpool.Pool) {
	t.Helper()
	pool := freshPool(t)
	if err := Migrate(context.Background(), pool, discardLogger()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	repo, err := NewRepository(pool)
	if err != nil {
		t.Fatalf("NewRepository: %v", err)
	}
	return repo, pool
}

func uuidN(n int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", n) }

// eventWithTasks builds a deterministic event + its two fan-out tasks. n keeps IDs
// unique across calls within a test.
func eventWithTasks(n int, provider domain.Provider, providerEventID string, receivedAt time.Time) (domain.WebhookEvent, []domain.DeliveryTask) {
	payload := fmt.Sprintf(`{"event":"charge.success","data":{"id":%q,"note":"héllo","n":%d}}`, providerEventID, n)
	ev := domain.WebhookEvent{
		ID:              uuidN(100000 + n*10),
		Provider:        provider,
		ProviderEventID: providerEventID,
		EventType:       "charge.success",
		Payload:         json.RawMessage(payload),
		PayloadHash:     domain.PayloadHash([]byte(payload)),
		TraceID:         fmt.Sprintf("%032x", n),
		RootSpanID:      fmt.Sprintf("%016x", n),
		ReceivedAt:      receivedAt.UTC().Truncate(time.Microsecond),
	}
	tasks := []domain.DeliveryTask{
		domain.NewPendingTask(uuidN(100000+n*10+1), ev.ID, domain.DeliveryTarget{
			Name: "orders-service", URL: "http://orders-service:8000/fulfill-order",
		}, ev.ReceivedAt, domain.DefaultMaxAttempts),
		domain.NewPendingTask(uuidN(100000+n*10+2), ev.ID, domain.DeliveryTarget{
			Name: "ledger-service", URL: "http://ledger-service:8000/credit-wallet",
		}, ev.ReceivedAt, domain.DefaultMaxAttempts),
	}
	return ev, tasks
}

func mustIngest(t *testing.T, repo *Repository, ev domain.WebhookEvent, tasks []domain.DeliveryTask) {
	t.Helper()
	out, err := repo.Ingest(context.Background(), ev, tasks)
	if err != nil {
		t.Fatalf("Ingest(%s): %v", ev.ProviderEventID, err)
	}
	if out.Result != domain.IngestCreated {
		t.Fatalf("Ingest(%s) result = %v, want created", ev.ProviderEventID, out.Result)
	}
}

func execSQL(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

func uuidOrFail(t *testing.T, s string) any {
	t.Helper()
	u, err := uuidParam(s)
	if err != nil {
		t.Fatalf("uuidParam(%q): %v", s, err)
	}
	return u
}

func countRows(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatalf("count %q: %v", sql, err)
	}
	return n
}

func jsonEqual(t *testing.T, a, b []byte) bool {
	t.Helper()
	var av, bv any
	if err := json.Unmarshal(a, &av); err != nil {
		t.Fatalf("invalid JSON %q: %v", a, err)
	}
	if err := json.Unmarshal(b, &bv); err != nil {
		t.Fatalf("invalid JSON %q: %v", b, err)
	}
	return reflect.DeepEqual(av, bv)
}

func intPtr(v int) *int { return &v }

func near(t *testing.T, label string, got, want time.Time, tolerance time.Duration) {
	t.Helper()
	diff := got.Sub(want)
	if diff < 0 {
		diff = -diff
	}
	if diff > tolerance {
		t.Fatalf("%s = %v, want within %v of %v (diff %v)", label, got, tolerance, want, diff)
	}
}

// ---- migrations -------------------------------------------------------------------

func TestMigrateAppliesRecordsAndIsIdempotent(t *testing.T) {
	pool := freshPool(t)
	ctx := context.Background()

	migrations, err := loadMigrations()
	if err != nil {
		t.Fatalf("loadMigrations: %v", err)
	}
	if len(migrations) == 0 {
		t.Fatal("no embedded migrations")
	}
	for _, m := range migrations {
		if len(m.Checksum) != 64 {
			t.Fatalf("migration %s checksum = %q, want 64 hex chars", m.Version, m.Checksum)
		}
		if _, err := hex.DecodeString(m.Checksum); err != nil {
			t.Fatalf("migration %s checksum is not hex: %v", m.Version, err)
		}
	}
	// The embedded 0001_init checksum must equal sha256 of the SQL payload.
	sum := sha256.Sum256([]byte(migrations[0].SQL))
	if got := hex.EncodeToString(sum[:]); got != migrations[0].Checksum {
		t.Fatalf("checksum mismatch: computed %s, recorded %s", got, migrations[0].Checksum)
	}
	if migrations[0].Version != "0001_init" {
		t.Fatalf("first migration version = %q, want 0001_init", migrations[0].Version)
	}

	if err := Migrate(ctx, pool, discardLogger()); err != nil {
		t.Fatalf("first Migrate: %v", err)
	}

	for _, table := range []string{"webhook_events", "delivery_tasks", "delivery_attempts", "schema_migrations"} {
		if n := countRows(t, pool, `SELECT count(*) FROM information_schema.tables WHERE table_schema='public' AND table_name=$1`, table); n != 1 {
			t.Fatalf("table %s missing after Migrate", table)
		}
	}
	for _, index := range []string{
		"idx_delivery_tasks_due", "idx_delivery_tasks_event_id", "idx_webhook_events_received_at",
		"idx_delivery_attempts_task_id", "idx_delivery_tasks_claim_due", "idx_delivery_tasks_claim_expired_lease",
	} {
		if n := countRows(t, pool, `SELECT count(*) FROM pg_indexes WHERE schemaname='public' AND indexname=$1`, index); n != 1 {
			t.Fatalf("index %s missing after Migrate", index)
		}
	}
	if n := countRows(t, pool, `SELECT count(*) FROM schema_migrations`); n != len(migrations) {
		t.Fatalf("schema_migrations rows = %d, want %d", n, len(migrations))
	}
	var version, checksum string
	if err := pool.QueryRow(ctx, `SELECT version, checksum FROM schema_migrations WHERE version='0001_init'`).Scan(&version, &checksum); err != nil {
		t.Fatalf("read schema_migrations: %v", err)
	}
	if checksum != migrations[0].Checksum {
		t.Fatalf("recorded checksum = %s, want %s", checksum, migrations[0].Checksum)
	}

	// Second run must be a no-op (no error, no duplicate rows).
	if err := Migrate(ctx, pool, discardLogger()); err != nil {
		t.Fatalf("second Migrate: %v", err)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM schema_migrations`); n != len(migrations) {
		t.Fatalf("schema_migrations rows after re-run = %d, want %d", n, len(migrations))
	}
}

func TestMigrateIsConcurrencySafe(t *testing.T) {
	pool := freshPool(t) // deliberately NOT pre-migrated
	migrations, err := loadMigrations()
	if err != nil {
		t.Fatalf("loadMigrations: %v", err)
	}
	ctx := context.Background()
	const migrators = 4
	start := make(chan struct{})
	errCh := make(chan error, migrators)
	var wg sync.WaitGroup
	for i := 0; i < migrators; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errCh <- Migrate(ctx, pool, discardLogger())
		}()
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent Migrate failed: %v", err)
		}
	}
	if n := countRows(t, pool, `SELECT count(*) FROM schema_migrations`); n != len(migrations) {
		t.Fatalf("schema_migrations rows = %d, want %d", n, len(migrations))
	}
	if n := countRows(t, pool, `SELECT count(*) FROM information_schema.tables WHERE table_schema='public' AND table_name='delivery_attempts'`); n != 1 {
		t.Fatal("delivery_attempts missing after concurrent Migrate")
	}
}

func TestMigrateDetectsChecksumDrift(t *testing.T) {
	pool := freshPool(t)
	ctx := context.Background()
	if err := Migrate(ctx, pool, discardLogger()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	execSQL(t, pool, `UPDATE schema_migrations SET checksum = $1 WHERE version = '0001_init'`, strings.Repeat("0", 64))
	err := Migrate(ctx, pool, discardLogger())
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("Migrate after drift error = %v, want checksum drift error", err)
	}
}

func TestMigrateRejectsNilPool(t *testing.T) {
	if err := Migrate(context.Background(), nil, discardLogger()); err == nil {
		t.Fatal("expected error for nil pool")
	}
}

// ---- ingest -----------------------------------------------------------------------

func TestIngestCreatedDuplicateAndConflict(t *testing.T) {
	repo, pool := newTestRepo(t)
	ctx := context.Background()
	t0 := time.Now().UTC().Add(-time.Minute)

	ev, tasks := eventWithTasks(1, domain.ProviderPaystack, "302961", t0)
	out, err := repo.Ingest(ctx, ev, tasks)
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if out.Result != domain.IngestCreated || out.Event.ID != ev.ID {
		t.Fatalf("created outcome = %+v", out)
	}

	// Stored event round-trips through JSONB and timestamptz.
	details, err := repo.GetEvent(ctx, ev.ID)
	if err != nil {
		t.Fatalf("GetEvent: %v", err)
	}
	gotEvent := details.Event
	if gotEvent.ID != ev.ID || gotEvent.Provider != ev.Provider || gotEvent.ProviderEventID != ev.ProviderEventID ||
		gotEvent.EventType != ev.EventType || gotEvent.PayloadHash != ev.PayloadHash ||
		gotEvent.TraceID != ev.TraceID || gotEvent.RootSpanID != ev.RootSpanID {
		t.Fatalf("stored event = %+v, want %+v", gotEvent, ev)
	}
	if !gotEvent.ReceivedAt.Equal(ev.ReceivedAt) {
		t.Fatalf("received_at = %v, want %v", gotEvent.ReceivedAt, ev.ReceivedAt)
	}
	if !jsonEqual(t, gotEvent.Payload, ev.Payload) {
		t.Fatalf("stored payload = %s, want JSON-equivalent to %s", gotEvent.Payload, ev.Payload)
	}
	if !strings.Contains(string(gotEvent.Payload), "héllo") {
		t.Fatalf("unicode payload was mangled: %s", gotEvent.Payload)
	}
	if len(details.Tasks) != 2 {
		t.Fatalf("tasks = %d, want 2", len(details.Tasks))
	}
	// listTasks orders by target_name: ledger-service, orders-service.
	if details.Tasks[0].TargetName != "ledger-service" || details.Tasks[1].TargetName != "orders-service" {
		t.Fatalf("task order = %s, %s", details.Tasks[0].TargetName, details.Tasks[1].TargetName)
	}
	for _, task := range details.Tasks {
		if task.Status != domain.StatusPending || task.AttemptCount != 0 || task.MaxAttempts != 5 || task.Version != 1 {
			t.Fatalf("task defaults = %+v", task)
		}
		if task.LockedUntil != nil || task.LastError != nil {
			t.Fatalf("task nullable fields = %+v", task)
		}
		if !task.NextAttemptAt.Equal(t0.Truncate(time.Microsecond)) || !task.UpdatedAt.Equal(t0.Truncate(time.Microsecond)) {
			t.Fatalf("task timestamps = %+v", task)
		}
	}
	if len(details.Attempts) != 0 {
		t.Fatalf("fresh event has %d attempts, want 0", len(details.Attempts))
	}

	// Same provider event ID + same raw body (same payload hash) → duplicate, even though
	// the retry arrives with different generated UUIDs/timestamps.
	dupEv, dupTasks := eventWithTasks(2, domain.ProviderPaystack, "302961", time.Now().UTC())
	dupEv.Payload = append(json.RawMessage(nil), ev.Payload...)
	dupEv.PayloadHash = ev.PayloadHash
	out, err = repo.Ingest(ctx, dupEv, dupTasks)
	if err != nil {
		t.Fatalf("duplicate Ingest: %v", err)
	}
	if out.Result != domain.IngestDuplicate {
		t.Fatalf("result = %v, want duplicate", out.Result)
	}
	if out.Event.ID != ev.ID || out.Event.TraceID != ev.TraceID || out.Event.RootSpanID != ev.RootSpanID || out.Event.PayloadHash != ev.PayloadHash {
		t.Fatalf("duplicate outcome event = %+v, want existing event", out.Event)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM webhook_events`); n != 1 {
		t.Fatalf("events count = %d, want 1", n)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM delivery_tasks`); n != 2 {
		t.Fatalf("tasks count = %d, want 2 (no new tasks for duplicates)", n)
	}

	// Same provider event ID + different payload → hash conflict; existing row untouched.
	conflictEv, conflictTasks := eventWithTasks(3, domain.ProviderPaystack, "302961", time.Now().UTC())
	out, err = repo.Ingest(ctx, conflictEv, conflictTasks)
	if err != nil {
		t.Fatalf("conflict Ingest: %v", err)
	}
	if out.Result != domain.IngestHashConflict {
		t.Fatalf("result = %v, want hash conflict", out.Result)
	}
	if out.Event.ID != ev.ID || out.Event.PayloadHash != ev.PayloadHash {
		t.Fatalf("conflict outcome event = %+v, want existing event with original hash", out.Event)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM webhook_events`); n != 1 {
		t.Fatalf("events count after conflict = %d, want 1", n)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM delivery_tasks`); n != 2 {
		t.Fatalf("tasks count after conflict = %d, want 2", n)
	}

	// Same provider_event_id under a DIFFERENT provider is a distinct event.
	stripeEv, stripeTasks := eventWithTasks(4, domain.ProviderStripe, "302961", time.Now().UTC())
	mustIngest(t, repo, stripeEv, stripeTasks)
	if n := countRows(t, pool, `SELECT count(*) FROM webhook_events`); n != 2 {
		t.Fatalf("events count after second provider = %d, want 2", n)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM delivery_tasks`); n != 4 {
		t.Fatalf("tasks count after second provider = %d, want 4", n)
	}
}

func TestIngestIsAtomicWhenTaskInsertFails(t *testing.T) {
	repo, pool := newTestRepo(t)
	ctx := context.Background()
	ev, tasks := eventWithTasks(5, domain.ProviderStripe, "evt_atomic", time.Now().UTC())
	// Violates UNIQUE (event_id, target_name): the second task duplicates the first target.
	tasks[1].TargetName = tasks[0].TargetName
	tasks[1].TargetURL = "http://duplicate-target:8000/x"

	_, err := repo.Ingest(ctx, ev, tasks)
	if err == nil {
		t.Fatal("expected Ingest to fail when a task insert violates the unique constraint")
	}
	if n := countRows(t, pool, `SELECT count(*) FROM webhook_events WHERE id = $1`, uuidOrFail(t, ev.ID)); n != 0 {
		t.Fatalf("event row survived a failed transaction: count %d", n)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM delivery_tasks WHERE event_id = $1`, uuidOrFail(t, ev.ID)); n != 0 {
		t.Fatalf("task rows survived a failed transaction: count %d", n)
	}
}

func TestIngestConcurrentSameEventExactlyOneWinner(t *testing.T) {
	repo, pool := newTestRepo(t)
	ctx := context.Background()
	const goroutines = 8

	baseEv, baseTasks := eventWithTasks(10, domain.ProviderPaystack, "race-event", time.Now().UTC().Add(-time.Minute))
	start := make(chan struct{})
	type result struct {
		out domain.IngestOutcome
		err error
	}
	results := make(chan result, goroutines)
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		ev, tasks := baseEv, baseTasks // same payload, provider event id, hash
		ev.ID = uuidN(700000 + i*10)
		ev.TraceID = fmt.Sprintf("%032x", 700000+i)
		ev.RootSpanID = fmt.Sprintf("%016x", 700000+i)
		tasks = []domain.DeliveryTask{
			domain.NewPendingTask(uuidN(700000+i*10+1), ev.ID, domain.DeliveryTarget{Name: "orders-service", URL: "http://orders-service:8000/fulfill-order"}, ev.ReceivedAt, 5),
			domain.NewPendingTask(uuidN(700000+i*10+2), ev.ID, domain.DeliveryTarget{Name: "ledger-service", URL: "http://ledger-service:8000/credit-wallet"}, ev.ReceivedAt, 5),
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			out, err := repo.Ingest(ctx, ev, tasks)
			results <- result{out: out, err: err}
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	created, duplicates := 0, 0
	var winnerID string
	for r := range results {
		if r.err != nil {
			t.Fatalf("concurrent Ingest error: %v", r.err)
		}
		switch r.out.Result {
		case domain.IngestCreated:
			created++
			winnerID = r.out.Event.ID
		case domain.IngestDuplicate:
			duplicates++
		default:
			t.Fatalf("unexpected ingest result %v", r.out.Result)
		}
	}
	if created != 1 || duplicates != goroutines-1 {
		t.Fatalf("created=%d duplicates=%d, want 1 and %d", created, duplicates, goroutines-1)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM webhook_events`); n != 1 {
		t.Fatalf("events count = %d, want 1", n)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM delivery_tasks`); n != 2 {
		t.Fatalf("tasks count = %d, want 2", n)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM delivery_tasks WHERE event_id = $1`, uuidOrFail(t, winnerID)); n != 2 {
		t.Fatalf("winner has %d tasks, want 2", n)
	}
}

// ---- claiming ---------------------------------------------------------------------

func TestClaimDueTasksSelectionLeasesAndStaleRecovery(t *testing.T) {
	repo, pool := newTestRepo(t)
	ctx := context.Background()
	now := time.Now().UTC().Add(-time.Minute)

	ev1, t1 := eventWithTasks(1, domain.ProviderPaystack, "claim-1", now)
	ev2, t2 := eventWithTasks(2, domain.ProviderPaystack, "claim-2", now)
	ev3, t3 := eventWithTasks(3, domain.ProviderStripe, "claim-3", now)
	mustIngest(t, repo, ev1, t1)
	mustIngest(t, repo, ev2, t2)
	mustIngest(t, repo, ev3, t3)

	// e1.orders: expired processing lease (stale), attempt_count already 2.
	execSQL(t, pool, `UPDATE delivery_tasks SET status='processing', attempt_count=2,
		locked_until=now() - interval '2 seconds', last_error='previous error',
		updated_at=now() - interval '2 seconds', next_attempt_at=now() - interval '5 seconds'
		WHERE id=$1`, uuidOrFail(t, t1[0].ID))
	// e1.ledger: live lease → must NOT be claimed.
	execSQL(t, pool, `UPDATE delivery_tasks SET status='processing', attempt_count=1,
		locked_until=now() + interval '1 hour', next_attempt_at=now() - interval '5 seconds'
		WHERE id=$1`, uuidOrFail(t, t1[1].ID))
	// e2.orders: due pending task.
	execSQL(t, pool, `UPDATE delivery_tasks SET next_attempt_at=now() - interval '3 seconds' WHERE id=$1`, uuidOrFail(t, t2[0].ID))
	// e2.ledger: pending but not due yet.
	execSQL(t, pool, `UPDATE delivery_tasks SET next_attempt_at=now() + interval '1 hour' WHERE id=$1`, uuidOrFail(t, t2[1].ID))
	// e3.orders: succeeded → never claimable, even with an old next_attempt_at.
	execSQL(t, pool, `UPDATE delivery_tasks SET status='succeeded', attempt_count=1,
		next_attempt_at=now() - interval '10 seconds' WHERE id=$1`, uuidOrFail(t, t3[0].ID))
	// e3.ledger: due retrying task.
	execSQL(t, pool, `UPDATE delivery_tasks SET status='retrying', attempt_count=0,
		next_attempt_at=now() - interval '1 second', last_error='boom' WHERE id=$1`, uuidOrFail(t, t3[1].ID))

	before := time.Now()
	claimed, err := repo.ClaimDueTasks(ctx, 2, 30*time.Second)
	after := time.Now()
	if err != nil {
		t.Fatalf("ClaimDueTasks: %v", err)
	}
	if len(claimed) != 2 {
		t.Fatalf("claimed %d tasks, want 2", len(claimed))
	}
	// Ordering: next_attempt_at ASC → e1.orders (-5s), e2.orders (-3s), e3.ledger (-1s).
	if claimed[0].Task.ID != t1[0].ID || claimed[1].Task.ID != t2[0].ID {
		t.Fatalf("claim order = [%s %s], want [%s %s]", claimed[0].Task.TargetName, claimed[1].Task.TargetName, "e1.orders", "e2.orders")
	}

	first := claimed[0]
	if first.Task.Status != domain.StatusProcessing || first.Task.AttemptCount != 3 || first.Task.Version != 1 {
		t.Fatalf("stale reclaim task state = %+v (attempt_count must increment from 2 to 3)", first.Task)
	}
	if first.Task.LockedUntil == nil {
		t.Fatal("claimed task has nil locked_until")
	}
	near(t, "locked_until", *first.Task.LockedUntil, before.Add(30*time.Second), 2500*time.Millisecond)
	if first.Task.LockedUntil.Before(before.Add(29*time.Second)) || first.Task.LockedUntil.After(after.Add(31*time.Second)) {
		t.Fatalf("locked_until %v outside expected 30s lease", first.Task.LockedUntil)
	}
	// Joined event data for delivery + spans.
	if first.TraceID != ev1.TraceID || first.RootSpanID != ev1.RootSpanID || first.EventType != ev1.EventType ||
		first.Provider != ev1.Provider || first.ProviderEventID != ev1.ProviderEventID {
		t.Fatalf("joined event fields = %+v, want trace %s root %s", first, ev1.TraceID, ev1.RootSpanID)
	}
	if !jsonEqual(t, first.Payload, ev1.Payload) {
		t.Fatalf("claimed payload = %s, want %s", first.Payload, ev1.Payload)
	}
	if first.Task.LastError == nil || *first.Task.LastError != "previous error" {
		t.Fatalf("last_error = %v, want previous error preserved until outcome recorded", first.Task.LastError)
	}

	second := claimed[1]
	if second.Task.Status != domain.StatusProcessing || second.Task.AttemptCount != 1 || second.Task.Version != 1 {
		t.Fatalf("fresh pending claim state = %+v", second.Task)
	}
	if second.TraceID != ev2.TraceID || second.ProviderEventID != ev2.ProviderEventID {
		t.Fatalf("second claimed event fields = %+v", second)
	}

	// Next claim picks only e3.ledger; live lease/succeeded/not-yet-due rows are excluded.
	claimed2, err := repo.ClaimDueTasks(ctx, 10, 30*time.Second)
	if err != nil {
		t.Fatalf("second ClaimDueTasks: %v", err)
	}
	if len(claimed2) != 1 || claimed2[0].Task.ID != t3[1].ID {
		t.Fatalf("second claim = %+v, want only e3.ledger", claimed2)
	}
	if claimed2[0].Task.Status != domain.StatusProcessing || claimed2[0].Task.AttemptCount != 1 {
		t.Fatalf("retrying task claim state = %+v", claimed2[0].Task)
	}

	// Nothing else is due now.
	claimed3, err := repo.ClaimDueTasks(ctx, 10, 30*time.Second)
	if err != nil || len(claimed3) != 0 {
		t.Fatalf("third claim = (%d tasks, %v), want 0", len(claimed3), err)
	}

	// Untouched rows kept their state.
	var status string
	var attemptCount int
	var locked time.Time
	if err := pool.QueryRow(ctx, `SELECT status, attempt_count, locked_until FROM delivery_tasks WHERE id=$1`, uuidOrFail(t, t1[1].ID)).Scan(&status, &attemptCount, &locked); err != nil {
		t.Fatalf("read e1.ledger: %v", err)
	}
	if status != "processing" || attemptCount != 1 || locked.Before(time.Now().Add(30*time.Minute)) {
		t.Fatalf("live-lease task was modified: status=%s attempts=%d locked=%v", status, attemptCount, locked)
	}
	if n := countRows(t, pool, `SELECT attempt_count FROM delivery_tasks WHERE id=$1`, uuidOrFail(t, t2[1].ID)); n != 0 {
		t.Fatalf("not-yet-due task attempt_count = %d, want 0", n)
	}

	// Expiring the first claim's lease makes it reclaimable with a fresh lease.
	execSQL(t, pool, `UPDATE delivery_tasks SET locked_until = now() - interval '1 second' WHERE id=$1`, uuidOrFail(t, first.Task.ID))
	beforeShort := time.Now()
	reclaimed, err := repo.ClaimDueTasks(ctx, 10, 5*time.Second)
	if err != nil {
		t.Fatalf("reclaim ClaimDueTasks: %v", err)
	}
	if len(reclaimed) != 1 || reclaimed[0].Task.ID != first.Task.ID {
		t.Fatalf("reclaim = %+v, want the expired task only", reclaimed)
	}
	if reclaimed[0].Task.AttemptCount != 4 {
		t.Fatalf("reclaimed attempt_count = %d, want 4", reclaimed[0].Task.AttemptCount)
	}
	if reclaimed[0].Task.LockedUntil == nil {
		t.Fatal("reclaimed task has nil locked_until")
	}
	near(t, "short lease locked_until", *reclaimed[0].Task.LockedUntil, beforeShort.Add(5*time.Second), 2*time.Second)

	// Degenerate inputs.
	if got, err := repo.ClaimDueTasks(ctx, 0, time.Second); err != nil || len(got) != 0 {
		t.Fatalf("ClaimDueTasks(limit=0) = (%v, %v), want empty nil error", got, err)
	}
	if _, err := repo.ClaimDueTasks(ctx, 1, 0); err == nil {
		t.Fatal("expected error for non-positive lease")
	}
}

func TestClaimDueTasksConcurrentWorkersNeverDuplicate(t *testing.T) {
	repo, pool := newTestRepo(t)
	ctx := context.Background()
	const events = 20
	received := time.Now().UTC().Add(-time.Minute)
	for i := 1; i <= events; i++ {
		ev, tasks := eventWithTasks(i, domain.ProviderPaystack, fmt.Sprintf("burst-%d", i), received)
		mustIngest(t, repo, ev, tasks)
	}
	const totalTasks = events * 2

	const workers = 4
	start := make(chan struct{})
	results := make(chan []string, workers)
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			var mine []string
			for {
				batch, err := repo.ClaimDueTasks(ctx, 10, 30*time.Second)
				if err != nil {
					errCh <- err
					return
				}
				if len(batch) == 0 {
					results <- mine
					return
				}
				for _, task := range batch {
					if task.Task.Status != domain.StatusProcessing || task.Task.AttemptCount != 1 {
						errCh <- fmt.Errorf("task %s claimed with status=%s attempt_count=%d", task.Task.ID, task.Task.Status, task.Task.AttemptCount)
						return
					}
					mine = append(mine, task.Task.ID)
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent claim error: %v", err)
	}

	seen := map[string]int{}
	batches := 0
	for mine := range results {
		batches++
		for _, id := range mine {
			seen[id]++
		}
	}
	if batches != workers {
		t.Fatalf("worker result batches = %d, want %d", batches, workers)
	}
	if len(seen) != totalTasks {
		t.Fatalf("distinct claimed tasks = %d, want %d", len(seen), totalTasks)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("task %s was claimed %d times across workers, want exactly 1", id, n)
		}
	}
	if n := countRows(t, pool, `SELECT count(*) FROM delivery_tasks WHERE status='processing' AND attempt_count=1`); n != totalTasks {
		t.Fatalf("processing tasks with attempt_count=1 = %d, want %d", n, totalTasks)
	}
}

// ---- attempt recording & fencing --------------------------------------------------

func TestRecordAttemptSuccessFailureAndDeadLetter(t *testing.T) {
	repo, pool := newTestRepo(t)
	ctx := context.Background()
	ev, tasks := eventWithTasks(1, domain.ProviderStripe, "evt_rec", time.Now().UTC().Add(-time.Minute))
	mustIngest(t, repo, ev, tasks)

	claimed, err := repo.ClaimDueTasks(ctx, 10, 30*time.Second)
	if err != nil || len(claimed) != 2 {
		t.Fatalf("ClaimDueTasks = (%d, %v), want 2", len(claimed), err)
	}
	byTarget := map[string]domain.ClaimedTask{}
	for _, c := range claimed {
		byTarget[c.Task.TargetName] = c
	}
	orders := byTarget["orders-service"]
	ledger := byTarget["ledger-service"]

	completed := time.Now().UTC().Truncate(time.Microsecond)

	// --- success ---
	okOutcome := domain.AttemptOutcome{
		AttemptID:     uuidN(900001),
		TaskID:        orders.Task.ID,
		Version:       orders.Task.Version,
		AttemptNumber: orders.Task.AttemptCount,
		WorkerID:      "worker-a",
		SpanID:        "00000000000000aa",
		Status:        domain.StatusSucceeded,
		HTTPStatus:    intPtr(200),
		Duration:      150 * time.Millisecond,
		CompletedAt:   completed,
	}
	applied, err := repo.RecordAttempt(ctx, okOutcome)
	if err != nil || !applied {
		t.Fatalf("RecordAttempt(success) = (%v, %v), want (true, nil)", applied, err)
	}
	var status string
	var attemptCount, version int
	var lockedUntil *time.Time
	var lastErr *string
	var updatedAt time.Time
	if err := pool.QueryRow(ctx, `SELECT status, attempt_count, version, locked_until, last_error, updated_at FROM delivery_tasks WHERE id=$1`, uuidOrFail(t, orders.Task.ID)).
		Scan(&status, &attemptCount, &version, &lockedUntil, &lastErr, &updatedAt); err != nil {
		t.Fatalf("read orders task: %v", err)
	}
	if status != "succeeded" || attemptCount != 1 || version != 1 || lockedUntil != nil || lastErr != nil {
		t.Fatalf("orders task after success: status=%s attempts=%d version=%d locked=%v lastErr=%v", status, attemptCount, version, lockedUntil, lastErr)
	}
	if !updatedAt.Equal(completed) {
		t.Fatalf("updated_at = %v, want %v", updatedAt, completed)
	}
	var (
		aStatus  *int
		duration int64
		aErr     *string
		aWorker  string
		aSpan    string
		aNum     int
		aCreated time.Time
	)
	if err := pool.QueryRow(ctx, `SELECT attempt_number, worker_id, span_id, http_status, duration_ms, error_message, created_at FROM delivery_attempts WHERE id=$1`, uuidOrFail(t, okOutcome.AttemptID)).
		Scan(&aNum, &aWorker, &aSpan, &aStatus, &duration, &aErr, &aCreated); err != nil {
		t.Fatalf("read success attempt: %v", err)
	}
	if aNum != 1 || aWorker != "worker-a" || aSpan != "00000000000000aa" || aStatus == nil || *aStatus != 200 || duration != 150 || aErr != nil || !aCreated.Equal(completed) {
		t.Fatalf("success attempt row = num %d worker %q span %q status %v dur %d err %v created %v", aNum, aWorker, aSpan, aStatus, duration, aErr, aCreated)
	}

	// --- failure → retrying with backoff schedule ---
	nextAttempt := completed.Add(2 * time.Second)
	retryOutcome := domain.AttemptOutcome{
		AttemptID:     uuidN(900002),
		TaskID:        ledger.Task.ID,
		Version:       ledger.Task.Version,
		AttemptNumber: ledger.Task.AttemptCount,
		WorkerID:      "worker-b",
		SpanID:        "00000000000000bb",
		Status:        domain.StatusRetrying,
		HTTPStatus:    intPtr(503),
		Duration:      4200 * time.Millisecond,
		ErrorMessage:  "non-2xx response: HTTP 503",
		NextAttemptAt: nextAttempt,
		CompletedAt:   completed,
	}
	applied, err = repo.RecordAttempt(ctx, retryOutcome)
	if err != nil || !applied {
		t.Fatalf("RecordAttempt(retrying) = (%v, %v), want (true, nil)", applied, err)
	}
	var nextAt time.Time
	if err := pool.QueryRow(ctx, `SELECT status, attempt_count, version, locked_until, last_error, next_attempt_at FROM delivery_tasks WHERE id=$1`, uuidOrFail(t, ledger.Task.ID)).
		Scan(&status, &attemptCount, &version, &lockedUntil, &lastErr, &nextAt); err != nil {
		t.Fatalf("read ledger task: %v", err)
	}
	if status != "retrying" || attemptCount != 1 || version != 1 || lockedUntil != nil {
		t.Fatalf("ledger task after retrying: status=%s attempts=%d version=%d locked=%v", status, attemptCount, version, lockedUntil)
	}
	if lastErr == nil || *lastErr != "non-2xx response: HTTP 503" {
		t.Fatalf("last_error = %v", lastErr)
	}
	if !nextAt.Equal(nextAttempt) {
		t.Fatalf("next_attempt_at = %v, want %v", nextAt, nextAttempt)
	}
	var httpStatus *int
	var aErrMsg *string
	if err := pool.QueryRow(ctx, `SELECT http_status, error_message, duration_ms, worker_id FROM delivery_attempts WHERE id=$1`, uuidOrFail(t, retryOutcome.AttemptID)).
		Scan(&httpStatus, &aErrMsg, &duration, &aWorker); err != nil {
		t.Fatalf("read retry attempt: %v", err)
	}
	if httpStatus == nil || *httpStatus != 503 || aErrMsg == nil || *aErrMsg != "non-2xx response: HTTP 503" || duration != 4200 || aWorker != "worker-b" {
		t.Fatalf("retry attempt row = http %v err %v dur %d worker %q", httpStatus, aErrMsg, duration, aWorker)
	}

	// --- dead letter at max attempt ---
	execSQL(t, pool, `UPDATE delivery_tasks SET status='pending', attempt_count=4, max_attempts=5,
		next_attempt_at=now() - interval '1 second', locked_until=NULL, last_error=NULL WHERE id=$1`, uuidOrFail(t, ledger.Task.ID))
	reclaimed, err := repo.ClaimDueTasks(ctx, 10, 30*time.Second)
	if err != nil || len(reclaimed) != 1 || reclaimed[0].Task.AttemptCount != 5 {
		t.Fatalf("claim at attempt 5 = (%+v, %v)", reclaimed, err)
	}
	deadTask := reclaimed[0]
	deadOutcome := domain.AttemptOutcome{
		AttemptID:     uuidN(900003),
		TaskID:        deadTask.Task.ID,
		Version:       deadTask.Task.Version,
		AttemptNumber: deadTask.Task.AttemptCount,
		WorkerID:      "worker-c",
		SpanID:        "00000000000000cc",
		Status:        domain.StatusDeadLetter,
		HTTPStatus:    intPtr(500),
		Duration:      10 * time.Millisecond,
		ErrorMessage:  "non-2xx response: HTTP 500",
		CompletedAt:   completed,
	}
	applied, err = repo.RecordAttempt(ctx, deadOutcome)
	if err != nil || !applied {
		t.Fatalf("RecordAttempt(dead_letter) = (%v, %v), want (true, nil)", applied, err)
	}
	if err := pool.QueryRow(ctx, `SELECT status, attempt_count, locked_until, last_error FROM delivery_tasks WHERE id=$1`, uuidOrFail(t, ledger.Task.ID)).
		Scan(&status, &attemptCount, &lockedUntil, &lastErr); err != nil {
		t.Fatalf("read dead task: %v", err)
	}
	if status != "dead_letter" || attemptCount != 5 || lockedUntil != nil || lastErr == nil || *lastErr != "non-2xx response: HTTP 500" {
		t.Fatalf("dead task state: status=%s attempts=%d locked=%v lastErr=%v", status, attemptCount, lockedUntil, lastErr)
	}

	// --- invalid outcome status is rejected before touching the database ---
	if _, err := repo.RecordAttempt(ctx, domain.AttemptOutcome{
		AttemptID: uuidN(900004), TaskID: ledger.Task.ID, Version: 1, AttemptNumber: 1,
		WorkerID: "w", SpanID: "s", Status: domain.StatusPending, CompletedAt: completed,
	}); err == nil {
		t.Fatal("expected error for non-terminal outcome status")
	}
	if n := countRows(t, pool, `SELECT count(*) FROM delivery_attempts WHERE id = $1`, uuidOrFail(t, uuidN(900004))); n != 0 {
		t.Fatalf("invalid outcome inserted %d audit rows, want 0", n)
	}

	// GetEvent exposes both attempts with the worker identity.
	details, err := repo.GetEvent(ctx, ev.ID)
	if err != nil {
		t.Fatalf("GetEvent: %v", err)
	}
	if len(details.Attempts) != 3 {
		t.Fatalf("attempts = %d, want 3", len(details.Attempts))
	}
}

func TestRecordAttemptFencedByReplay(t *testing.T) {
	repo, pool := newTestRepo(t)
	ctx := context.Background()
	ev, tasks := eventWithTasks(2, domain.ProviderPaystack, "fence-replay", time.Now().UTC().Add(-time.Minute))
	mustIngest(t, repo, ev, tasks)

	claimed, err := repo.ClaimDueTasks(ctx, 10, 30*time.Second)
	if err != nil || len(claimed) != 2 {
		t.Fatalf("claim = (%d, %v)", len(claimed), err)
	}
	target := claimed[0]
	if target.Task.AttemptCount != 1 || target.Task.Version != 1 {
		t.Fatalf("initial claim = %+v", target.Task)
	}

	// Admin replay while the worker is still delivering: version 1 → 2, reset to pending.
	replayed, err := repo.ReplayTask(ctx, target.Task.ID, 1)
	if err != nil {
		t.Fatalf("ReplayTask: %v", err)
	}
	if replayed.Version != 2 || replayed.Status != domain.StatusPending || replayed.AttemptCount != 0 {
		t.Fatalf("replayed task = %+v", replayed)
	}

	// The stale worker now finishes its HTTP call and tries to record success using the
	// fencing values from its claim (version 1, attempt 1).
	stale := domain.AttemptOutcome{
		AttemptID:     uuidN(910001),
		TaskID:        target.Task.ID,
		Version:       1,
		AttemptNumber: 1,
		WorkerID:      "stale-worker",
		SpanID:        "0000000000000011",
		Status:        domain.StatusSucceeded,
		HTTPStatus:    intPtr(200),
		Duration:      50 * time.Millisecond,
		CompletedAt:   time.Now().UTC(),
	}
	applied, err := repo.RecordAttempt(ctx, stale)
	if err != nil {
		t.Fatalf("RecordAttempt(stale): %v", err)
	}
	if applied {
		t.Fatal("stale outcome must be fenced out (applied=false) after a replay bumped version")
	}

	// The audit row still exists: the HTTP call really happened.
	if n := countRows(t, pool, `SELECT count(*) FROM delivery_attempts WHERE task_id = $1`, uuidOrFail(t, target.Task.ID)); n != 1 {
		t.Fatalf("audit rows for fenced attempt = %d, want 1", n)
	}
	// The task was NOT overwritten: still pending, version 2, attempt_count 0.
	var status string
	var version, attemptCount int
	var lockedUntil *time.Time
	var lastErr *string
	if err := pool.QueryRow(ctx, `SELECT status, version, attempt_count, locked_until, last_error FROM delivery_tasks WHERE id=$1`, uuidOrFail(t, target.Task.ID)).
		Scan(&status, &version, &attemptCount, &lockedUntil, &lastErr); err != nil {
		t.Fatalf("read fenced task: %v", err)
	}
	if status != "pending" || version != 2 || attemptCount != 0 || lockedUntil != nil || lastErr != nil {
		t.Fatalf("fenced task was overwritten: status=%s version=%d attempts=%d locked=%v lastErr=%v", status, version, attemptCount, lockedUntil, lastErr)
	}

	// The replayed task gets claimed again at version 2 and a fresh attempt can succeed.
	reclaimed, err := repo.ClaimDueTasks(ctx, 10, 30*time.Second)
	if err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	var fresh *domain.ClaimedTask
	for i := range reclaimed {
		if reclaimed[i].Task.ID == target.Task.ID {
			fresh = &reclaimed[i]
		}
	}
	if fresh == nil || fresh.Task.Version != 2 || fresh.Task.AttemptCount != 1 {
		t.Fatalf("fresh claim after replay = %+v", fresh)
	}
	applied, err = repo.RecordAttempt(ctx, domain.AttemptOutcome{
		AttemptID: uuidN(910002), TaskID: fresh.Task.ID, Version: fresh.Task.Version, AttemptNumber: fresh.Task.AttemptCount,
		WorkerID: "worker-new", SpanID: "0000000000000022", Status: domain.StatusSucceeded,
		HTTPStatus: intPtr(200), Duration: 20 * time.Millisecond, CompletedAt: time.Now().UTC(),
	})
	if err != nil || !applied {
		t.Fatalf("fresh RecordAttempt = (%v, %v), want (true, nil)", applied, err)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM delivery_attempts WHERE task_id = $1`, uuidOrFail(t, target.Task.ID)); n != 2 {
		t.Fatalf("audit rows after fresh attempt = %d, want 2", n)
	}
}

func TestRecordAttemptFencedByLeaseReclaim(t *testing.T) {
	repo, pool := newTestRepo(t)
	ctx := context.Background()
	ev, tasks := eventWithTasks(3, domain.ProviderStripe, "fence-reclaim", time.Now().UTC().Add(-time.Minute))
	mustIngest(t, repo, ev, tasks)

	first, err := repo.ClaimDueTasks(ctx, 10, 30*time.Second)
	if err != nil || len(first) != 2 {
		t.Fatalf("first claim = (%d, %v)", len(first), err)
	}
	victim := first[0]

	// Simulate a hung worker: the lease expires and another worker reclaims the task.
	execSQL(t, pool, `UPDATE delivery_tasks SET locked_until = now() - interval '1 second' WHERE id=$1`, uuidOrFail(t, victim.Task.ID))
	second, err := repo.ClaimDueTasks(ctx, 10, 30*time.Second)
	if err != nil || len(second) != 1 || second[0].Task.ID != victim.Task.ID {
		t.Fatalf("reclaim = (%+v, %v), want victim task", second, err)
	}
	reclaimer := second[0]
	if reclaimer.Task.AttemptCount != 2 || reclaimer.Task.Version != victim.Task.Version {
		t.Fatalf("reclaimed task attempt/version = %d/%d, want 2/%d (claim must not bump version)", reclaimer.Task.AttemptCount, reclaimer.Task.Version, victim.Task.Version)
	}

	// The old worker finally responds with success but uses attempt_number=1 → fenced.
	applied, err := repo.RecordAttempt(ctx, domain.AttemptOutcome{
		AttemptID: uuidN(920001), TaskID: victim.Task.ID, Version: 1, AttemptNumber: 1,
		WorkerID: "hung-worker", SpanID: "0000000000000033", Status: domain.StatusSucceeded,
		HTTPStatus: intPtr(200), Duration: 500 * time.Millisecond, CompletedAt: time.Now().UTC(),
	})
	if err != nil || applied {
		t.Fatalf("old attempt RecordAttempt = (%v, %v), want (false, nil) — fenced by attempt_count", applied, err)
	}

	// The reclaimer's attempt (attempt_number=2) applies and fails into retrying.
	nextAt := time.Now().UTC().Add(4 * time.Second)
	applied, err = repo.RecordAttempt(ctx, domain.AttemptOutcome{
		AttemptID: uuidN(920002), TaskID: reclaimer.Task.ID, Version: reclaimer.Task.Version, AttemptNumber: 2,
		WorkerID: "reclaimer", SpanID: "0000000000000044", Status: domain.StatusRetrying,
		HTTPStatus: intPtr(503), Duration: 80 * time.Millisecond, ErrorMessage: "non-2xx response: HTTP 503",
		NextAttemptAt: nextAt, CompletedAt: time.Now().UTC(),
	})
	if err != nil || !applied {
		t.Fatalf("reclaimer RecordAttempt = (%v, %v), want (true, nil)", applied, err)
	}

	var status string
	var attemptCount int
	if err := pool.QueryRow(ctx, `SELECT status, attempt_count FROM delivery_tasks WHERE id=$1`, uuidOrFail(t, victim.Task.ID)).Scan(&status, &attemptCount); err != nil {
		t.Fatalf("read task: %v", err)
	}
	if status != "retrying" || attemptCount != 2 {
		t.Fatalf("task state = %s/%d, want retrying/2", status, attemptCount)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM delivery_attempts WHERE task_id = $1`, uuidOrFail(t, victim.Task.ID)); n != 2 {
		t.Fatalf("audit rows = %d, want 2 (both calls logged)", n)
	}
	var workers []string
	rows, err := pool.Query(ctx, `SELECT worker_id FROM delivery_attempts WHERE task_id = $1 ORDER BY attempt_number`, uuidOrFail(t, victim.Task.ID))
	if err != nil {
		t.Fatalf("query workers: %v", err)
	}
	for rows.Next() {
		var w string
		if err := rows.Scan(&w); err != nil {
			t.Fatalf("scan worker: %v", err)
		}
		workers = append(workers, w)
	}
	rows.Close()
	if !reflect.DeepEqual(workers, []string{"hung-worker", "reclaimer"}) {
		t.Fatalf("attempt workers = %v, want [hung-worker reclaimer]", workers)
	}
}

// ---- replay -----------------------------------------------------------------------

func TestReplayTaskOptimisticLock(t *testing.T) {
	repo, pool := newTestRepo(t)
	ctx := context.Background()
	ev, tasks := eventWithTasks(1, domain.ProviderPaystack, "replay-1", time.Now().UTC().Add(-time.Minute))
	mustIngest(t, repo, ev, tasks)

	claimed, err := repo.ClaimDueTasks(ctx, 10, 30*time.Second)
	if err != nil || len(claimed) != 2 {
		t.Fatalf("claim = (%d, %v)", len(claimed), err)
	}
	target := claimed[0]

	// Record a failure first so last_error/locked_until/attempt_count are non-default.
	applied, err := repo.RecordAttempt(ctx, domain.AttemptOutcome{
		AttemptID: uuidN(930001), TaskID: target.Task.ID, Version: 1, AttemptNumber: 1,
		WorkerID: "w1", SpanID: "0000000000000055", Status: domain.StatusRetrying,
		HTTPStatus: intPtr(503), Duration: 10 * time.Millisecond, ErrorMessage: "non-2xx response: HTTP 503",
		NextAttemptAt: time.Now().UTC().Add(time.Hour), CompletedAt: time.Now().UTC(),
	})
	if err != nil || !applied {
		t.Fatalf("RecordAttempt = (%v, %v)", applied, err)
	}

	// Wrong version → conflict; durable state unchanged.
	if _, err := repo.ReplayTask(ctx, target.Task.ID, 99); !errors.Is(err, domain.ErrVersionConflict) {
		t.Fatalf("ReplayTask(wrong version) error = %v, want ErrVersionConflict", err)
	}
	if n := countRows(t, pool, `SELECT version FROM delivery_tasks WHERE id=$1`, uuidOrFail(t, target.Task.ID)); n != 1 {
		t.Fatalf("version after rejected replay = %d, want 1", n)
	}

	// Missing task → ErrTaskNotFound.
	if _, err := repo.ReplayTask(ctx, uuidN(999999), 1); !errors.Is(err, domain.ErrTaskNotFound) {
		t.Fatalf("ReplayTask(missing) error = %v, want ErrTaskNotFound", err)
	}
	// Malformed UUID → error (the app service normally rejects this earlier).
	if _, err := repo.ReplayTask(ctx, "not-a-uuid", 1); err == nil {
		t.Fatal("expected error for malformed UUID")
	}

	// Matching version → atomic reset: pending, attempt_count 0, version+1, due now.
	before := time.Now().UTC()
	replayed, err := repo.ReplayTask(ctx, target.Task.ID, 1)
	after := time.Now().UTC()
	if err != nil {
		t.Fatalf("ReplayTask: %v", err)
	}
	if replayed.ID != target.Task.ID || replayed.EventID != ev.ID {
		t.Fatalf("replayed identity = %+v", replayed)
	}
	if replayed.Status != domain.StatusPending || replayed.AttemptCount != 0 || replayed.Version != 2 {
		t.Fatalf("replayed state = status %s attempt_count %d version %d, want pending/0/2", replayed.Status, replayed.AttemptCount, replayed.Version)
	}
	if replayed.MaxAttempts != 5 || replayed.TargetName != target.Task.TargetName || replayed.TargetURL != target.Task.TargetURL {
		t.Fatalf("replayed static fields = %+v", replayed)
	}
	if replayed.LockedUntil != nil || replayed.LastError != nil {
		t.Fatalf("replayed nullable fields = locked %v lastErr %v, want nil", replayed.LockedUntil, replayed.LastError)
	}
	if replayed.NextAttemptAt.Before(before.Add(-time.Second)) || replayed.NextAttemptAt.After(after.Add(time.Second)) {
		t.Fatalf("replayed next_attempt_at = %v, want about now (%v..%v)", replayed.NextAttemptAt, before, after)
	}
	if replayed.UpdatedAt.Before(before.Add(-time.Second)) || replayed.UpdatedAt.After(after.Add(time.Second)) {
		t.Fatalf("replayed updated_at = %v, want about now", replayed.UpdatedAt)
	}

	// The same expected version now conflicts (classic stale-admin double submit).
	if _, err := repo.ReplayTask(ctx, target.Task.ID, 1); !errors.Is(err, domain.ErrVersionConflict) {
		t.Fatalf("second ReplayTask(version 1) error = %v, want ErrVersionConflict", err)
	}

	// The replayed task is immediately claimable again, still at version 2.
	reclaimed, err := repo.ClaimDueTasks(ctx, 10, 30*time.Second)
	if err != nil {
		t.Fatalf("claim after replay: %v", err)
	}
	found := false
	for _, c := range reclaimed {
		if c.Task.ID == target.Task.ID {
			found = true
			if c.Task.Version != 2 || c.Task.AttemptCount != 1 || c.Task.Status != domain.StatusProcessing {
				t.Fatalf("reclaimed after replay = %+v", c.Task)
			}
		}
	}
	if !found {
		t.Fatalf("replayed task was not claimed: %+v", reclaimed)
	}
}

func TestReplayTaskConcurrentOnlyOneWins(t *testing.T) {
	repo, pool := newTestRepo(t)
	ctx := context.Background()
	ev, tasks := eventWithTasks(2, domain.ProviderPaystack, "replay-race", time.Now().UTC().Add(-time.Minute))
	mustIngest(t, repo, ev, tasks)
	taskID := tasks[0].ID

	const contenders = 8
	start := make(chan struct{})
	errs := make(chan error, contenders)
	var wg sync.WaitGroup
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := repo.ReplayTask(ctx, taskID, 1)
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errs)

	wins, conflicts := 0, 0
	for err := range errs {
		switch {
		case err == nil:
			wins++
		case errors.Is(err, domain.ErrVersionConflict):
			conflicts++
		default:
			t.Fatalf("unexpected ReplayTask error: %v", err)
		}
	}
	if wins != 1 || conflicts != contenders-1 {
		t.Fatalf("wins=%d conflicts=%d, want 1 and %d", wins, conflicts, contenders-1)
	}
	if n := countRows(t, pool, `SELECT version FROM delivery_tasks WHERE id=$1`, uuidOrFail(t, taskID)); n != 2 {
		t.Fatalf("final version = %d, want 2", n)
	}
}

// ---- reads ------------------------------------------------------------------------

func TestListAndGetEvents(t *testing.T) {
	repo, _ := newTestRepo(t)
	ctx := context.Background()
	base := time.Now().UTC().Add(-10 * time.Minute).Truncate(time.Microsecond)

	ev1, t1 := eventWithTasks(1, domain.ProviderPaystack, "list-1", base)
	mustIngest(t, repo, ev1, t1)

	// Produce two attempts by different workers on ev1's orders task.
	claimed, err := repo.ClaimDueTasks(ctx, 10, 30*time.Second)
	if err != nil || len(claimed) != 2 {
		t.Fatalf("claim ev1 = (%d, %v)", len(claimed), err)
	}
	var ordersTask domain.ClaimedTask
	for _, c := range claimed {
		if c.Task.TargetName == "orders-service" {
			ordersTask = c
		}
	}
	attempt1At := base.Add(30 * time.Second)
	applied, err := repo.RecordAttempt(ctx, domain.AttemptOutcome{
		AttemptID: uuidN(940001), TaskID: ordersTask.Task.ID, Version: 1, AttemptNumber: 1,
		WorkerID: "worker-one", SpanID: "0000000000000061", Status: domain.StatusRetrying,
		HTTPStatus: intPtr(503), Duration: 77 * time.Millisecond, ErrorMessage: "non-2xx response: HTTP 503",
		NextAttemptAt: time.Now().UTC().Add(-time.Second), CompletedAt: attempt1At,
	})
	if err != nil || !applied {
		t.Fatalf("record attempt 1 = (%v, %v)", applied, err)
	}
	reclaimed, err := repo.ClaimDueTasks(ctx, 10, 30*time.Second)
	if err != nil || len(reclaimed) != 1 || reclaimed[0].Task.ID != ordersTask.Task.ID || reclaimed[0].Task.AttemptCount != 2 {
		t.Fatalf("reclaim orders task = (%+v, %v)", reclaimed, err)
	}
	attempt2At := base.Add(45 * time.Second)
	applied, err = repo.RecordAttempt(ctx, domain.AttemptOutcome{
		AttemptID: uuidN(940002), TaskID: ordersTask.Task.ID, Version: 1, AttemptNumber: 2,
		WorkerID: "worker-two", SpanID: "0000000000000062", Status: domain.StatusSucceeded,
		HTTPStatus: intPtr(200), Duration: 42 * time.Millisecond, CompletedAt: attempt2At,
	})
	if err != nil || !applied {
		t.Fatalf("record attempt 2 = (%v, %v)", applied, err)
	}

	ev2, t2 := eventWithTasks(2, domain.ProviderStripe, "list-2", base.Add(5*time.Minute))
	mustIngest(t, repo, ev2, t2)
	ev3, t3 := eventWithTasks(3, domain.ProviderStripe, "list-3", base.Add(6*time.Minute))
	mustIngest(t, repo, ev3, t3)

	// ListEvents: newest first, limit respected, each event carries its tasks.
	listed, err := repo.ListEvents(ctx, 2)
	if err != nil {
		t.Fatalf("ListEvents: %v", err)
	}
	if len(listed) != 2 {
		t.Fatalf("listed %d events, want 2", len(listed))
	}
	if listed[0].Event.ID != ev3.ID || listed[1].Event.ID != ev2.ID {
		t.Fatalf("list order = [%s %s], want [ev3 ev2]", listed[0].Event.ProviderEventID, listed[1].Event.ProviderEventID)
	}
	for i, item := range listed {
		if len(item.Tasks) != 2 {
			t.Fatalf("listed[%d] tasks = %d, want 2", i, len(item.Tasks))
		}
		if item.Tasks[0].TargetName != "ledger-service" || item.Tasks[1].TargetName != "orders-service" {
			t.Fatalf("listed[%d] task order wrong: %s, %s", i, item.Tasks[0].TargetName, item.Tasks[1].TargetName)
		}
		for _, task := range item.Tasks {
			if task.Version != 1 || task.Status != domain.StatusPending || task.AttemptCount != 0 {
				t.Fatalf("listed[%d] task state = %+v", i, task)
			}
		}
	}
	if !jsonEqual(t, listed[0].Event.Payload, ev3.Payload) {
		t.Fatalf("listed payload = %s, want %s", listed[0].Event.Payload, ev3.Payload)
	}

	listedAll, err := repo.ListEvents(ctx, 100)
	if err != nil || len(listedAll) != 3 {
		t.Fatalf("ListEvents(100) = (%d, %v), want 3", len(listedAll), err)
	}
	if listedAll[2].Event.ID != ev1.ID || len(listedAll[2].Tasks) != 2 {
		t.Fatalf("oldest listed event = %+v", listedAll[2])
	}
	if listedZero, err := repo.ListEvents(ctx, 0); err != nil || len(listedZero) != 0 {
		t.Fatalf("ListEvents(0) = (%v, %v), want empty non-error", listedZero, err)
	}

	// GetEvent: event + tasks + attempts ordered oldest first.
	details, err := repo.GetEvent(ctx, ev1.ID)
	if err != nil {
		t.Fatalf("GetEvent: %v", err)
	}
	if details.Event.ID != ev1.ID || details.Event.ProviderEventID != "list-1" {
		t.Fatalf("detail event = %+v", details.Event)
	}
	if len(details.Tasks) != 2 {
		t.Fatalf("detail tasks = %d, want 2", len(details.Tasks))
	}
	taskByTarget := map[string]domain.DeliveryTask{}
	for _, task := range details.Tasks {
		taskByTarget[task.TargetName] = task
	}
	orders := taskByTarget["orders-service"]
	if orders.Status != domain.StatusSucceeded || orders.AttemptCount != 2 || orders.Version != 1 || orders.LastError != nil || orders.LockedUntil != nil {
		t.Fatalf("orders task = %+v", orders)
	}
	ledger := taskByTarget["ledger-service"]
	if ledger.Status != domain.StatusProcessing || ledger.AttemptCount != 1 || ledger.LockedUntil == nil {
		t.Fatalf("ledger task = %+v", ledger)
	}
	if len(details.Attempts) != 2 {
		t.Fatalf("attempts = %d, want 2", len(details.Attempts))
	}
	a1, a2 := details.Attempts[0], details.Attempts[1]
	if a1.ID != uuidN(940001) || a1.TaskID != orders.ID || a1.AttemptNumber != 1 || a1.WorkerID != "worker-one" ||
		a1.SpanID != "0000000000000061" || a1.HTTPStatus == nil || *a1.HTTPStatus != 503 || a1.DurationMs != 77 ||
		a1.ErrorMessage == nil || *a1.ErrorMessage != "non-2xx response: HTTP 503" || !a1.CreatedAt.Equal(attempt1At) {
		t.Fatalf("attempt 1 = %+v", a1)
	}
	if a2.ID != uuidN(940002) || a2.AttemptNumber != 2 || a2.WorkerID != "worker-two" ||
		a2.HTTPStatus == nil || *a2.HTTPStatus != 200 || a2.DurationMs != 42 || a2.ErrorMessage != nil || !a2.CreatedAt.Equal(attempt2At) {
		t.Fatalf("attempt 2 = %+v", a2)
	}
	if details.Attempts[0].CreatedAt.After(details.Attempts[1].CreatedAt) {
		t.Fatal("attempts must be ordered oldest first")
	}

	// Missing event → domain.ErrEventNotFound.
	if _, err := repo.GetEvent(ctx, uuidN(999998)); !errors.Is(err, domain.ErrEventNotFound) {
		t.Fatalf("GetEvent(missing) error = %v, want ErrEventNotFound", err)
	}
	// Malformed UUID → error.
	if _, err := repo.GetEvent(ctx, "nope"); err == nil {
		t.Fatal("expected error for malformed event UUID")
	}

	// Ping readiness.
	if err := repo.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := repo.Ping(cancelled); err == nil {
		t.Fatal("Ping with cancelled context should fail")
	}
}

// ---- schema constraints & cascade -------------------------------------------------

func TestSchemaConstraintsAndCascade(t *testing.T) {
	repo, pool := newTestRepo(t)
	ctx := context.Background()
	ev, tasks := eventWithTasks(1, domain.ProviderPaystack, "constraints", time.Now().UTC().Add(-time.Minute))
	mustIngest(t, repo, ev, tasks)
	claimed, err := repo.ClaimDueTasks(ctx, 10, 30*time.Second)
	if err != nil || len(claimed) != 2 {
		t.Fatalf("claim = (%d, %v)", len(claimed), err)
	}
	applied, err := repo.RecordAttempt(ctx, domain.AttemptOutcome{
		AttemptID: uuidN(950001), TaskID: claimed[0].Task.ID, Version: 1, AttemptNumber: 1,
		WorkerID: "w", SpanID: "0000000000000071", Status: domain.StatusSucceeded,
		HTTPStatus: intPtr(200), CompletedAt: time.Now().UTC(),
	})
	if err != nil || !applied {
		t.Fatalf("RecordAttempt = (%v, %v)", applied, err)
	}

	// CHECK constraints reject unknown provider/status and negative counters.
	badSQL := []struct {
		name string
		sql  string
		args []any
	}{
		{"invalid provider", `INSERT INTO webhook_events (id, provider, provider_event_id, event_type, payload, payload_hash, trace_id, root_span_id)
			VALUES ($1, 'paypal', 'x', 't', '{}'::jsonb, $2, $3, $4)`,
			[]any{uuidOrFail(t, uuidN(960001)), strings.Repeat("a", 64), strings.Repeat("b", 32), strings.Repeat("c", 16)}},
		{"invalid status", `UPDATE delivery_tasks SET status='done' WHERE id=$1`, []any{uuidOrFail(t, tasks[0].ID)}},
		{"negative attempt_count", `UPDATE delivery_tasks SET attempt_count=-1 WHERE id=$1`, []any{uuidOrFail(t, tasks[0].ID)}},
		{"bad payload_hash format", `INSERT INTO webhook_events (id, provider, provider_event_id, event_type, payload, payload_hash, trace_id, root_span_id)
			VALUES ($1, 'stripe', 'y', 't', '{}'::jsonb, 'short', $2, $3)`,
			[]any{uuidOrFail(t, uuidN(960002)), strings.Repeat("b", 32), strings.Repeat("c", 16)}},
		{"duplicate event target", `INSERT INTO delivery_tasks (id, event_id, target_name, target_url)
			VALUES ($1, $2, 'orders-service', 'http://x')`, []any{uuidOrFail(t, uuidN(960003)), uuidOrFail(t, ev.ID)}},
	}
	for _, tc := range badSQL {
		if _, err := pool.Exec(ctx, tc.sql, tc.args...); err == nil {
			t.Fatalf("%s: expected constraint violation", tc.name)
		}
	}

	// Deleting an event cascades to tasks and attempts.
	execSQL(t, pool, `DELETE FROM webhook_events WHERE id=$1`, uuidOrFail(t, ev.ID))
	if n := countRows(t, pool, `SELECT count(*) FROM delivery_tasks`); n != 0 {
		t.Fatalf("tasks after cascade delete = %d, want 0", n)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM delivery_attempts`); n != 0 {
		t.Fatalf("attempts after cascade delete = %d, want 0", n)
	}
}

// ---- circuit deferral, queue stats, and LISTEN/NOTIFY ------------------------------

func TestRecordAttemptSkippedDecrementsAttemptWithoutAuditRow(t *testing.T) {
	repo, pool := newTestRepo(t)
	ctx := context.Background()
	ev, tasks := eventWithTasks(1, domain.ProviderPaystack, "skipped", time.Now().UTC().Add(-time.Minute))
	mustIngest(t, repo, ev, tasks)
	claimed, err := repo.ClaimDueTasks(ctx, 1, 30*time.Second)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("ClaimDueTasks = (%d, %v)", len(claimed), err)
	}
	task := claimed[0]
	if task.Task.AttemptCount != 1 {
		t.Fatalf("attempt_count after claim = %d, want 1", task.Task.AttemptCount)
	}
	retryAt := time.Now().UTC().Add(10 * time.Second).Truncate(time.Microsecond)
	outcome := domain.AttemptOutcome{
		TaskID:        task.Task.ID,
		Version:       task.Task.Version,
		AttemptNumber: task.Task.AttemptCount,
		WorkerID:      "worker-a",
		Status:        domain.StatusRetrying,
		Skipped:       true,
		ErrorMessage:  "circuit open for target orders-service",
		NextAttemptAt: retryAt,
		CompletedAt:   retryAt.Add(-10 * time.Second),
	}
	applied, err := repo.RecordAttempt(ctx, outcome)
	if err != nil || !applied {
		t.Fatalf("RecordAttempt(skipped) = (%v, %v), want (true, nil)", applied, err)
	}
	var status string
	var attemptCount, version int
	var lockedUntil *time.Time
	var lastErr *string
	var nextAttempt time.Time
	if err := pool.QueryRow(ctx, `SELECT status, attempt_count, version, locked_until, last_error, next_attempt_at FROM delivery_tasks WHERE id=$1`, uuidOrFail(t, task.Task.ID)).
		Scan(&status, &attemptCount, &version, &lockedUntil, &lastErr, &nextAttempt); err != nil {
		t.Fatalf("read deferred task: %v", err)
	}
	if status != "retrying" || attemptCount != 0 || version != 1 || lockedUntil != nil {
		t.Fatalf("deferred task = status %s attempts %d version %d locked %v", status, attemptCount, version, lockedUntil)
	}
	if lastErr == nil || !strings.Contains(*lastErr, "circuit open") || !nextAttempt.Equal(retryAt) {
		t.Fatalf("deferred task error/next = %v / %v", lastErr, nextAttempt)
	}
	if n := countRows(t, pool, `SELECT count(*) FROM delivery_attempts`); n != 0 {
		t.Fatalf("audit attempts after skipped outcome = %d, want 0", n)
	}
	if applied, err := repo.RecordAttempt(ctx, outcome); err != nil || applied {
		t.Fatalf("stale skipped outcome = (%v, %v), want (false, nil) after task left processing", applied, err)
	}
}

func TestQueueStatsReportsStatusesDueAndOldestAge(t *testing.T) {
	repo, pool := newTestRepo(t)
	ctx := context.Background()
	ev, tasks := eventWithTasks(1, domain.ProviderStripe, "stats", time.Now().UTC().Add(-time.Minute))
	mustIngest(t, repo, ev, tasks)
	if _, err := repo.ClaimDueTasks(ctx, 1, 30*time.Second); err != nil {
		t.Fatalf("claim: %v", err)
	}
	// Make the remaining pending task due two seconds in the past so the age is stable.
	execSQL(t, pool, `UPDATE delivery_tasks SET next_attempt_at = now() - interval '2 seconds' WHERE status = 'pending'`)
	stats, err := repo.QueueStats(ctx)
	if err != nil {
		t.Fatalf("QueueStats: %v", err)
	}
	if stats.Statuses[domain.StatusPending] != 1 || stats.Statuses[domain.StatusProcessing] != 1 {
		t.Fatalf("status counts = %v", stats.Statuses)
	}
	if stats.DueTasks != 1 {
		t.Fatalf("DueTasks = %d, want 1 (processing lease still live)", stats.DueTasks)
	}
	if stats.OldestDueSeconds < 1.5 || stats.OldestDueSeconds > 60 {
		t.Fatalf("OldestDueSeconds = %v, want ~2+", stats.OldestDueSeconds)
	}
	// Expire the processing lease: it becomes due too.
	execSQL(t, pool, `UPDATE delivery_tasks SET locked_until = now() - interval '1 second' WHERE status = 'processing'`)
	stats, err = repo.QueueStats(ctx)
	if err != nil {
		t.Fatalf("QueueStats after lease expiry: %v", err)
	}
	if stats.DueTasks != 2 {
		t.Fatalf("DueTasks after expired lease = %d, want 2", stats.DueTasks)
	}
}

func TestTaskSignalReceivesPublishedWakeupAndStopsOnCancel(t *testing.T) {
	repo, _ := newTestRepo(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wakes := make(chan struct{}, 4)
	done := make(chan error, 1)
	go func() {
		done <- repo.ListenTaskAvailable(ctx, func() {
			select {
			case wakes <- struct{}{}:
			default:
			}
		})
	}()

	deadline := time.Now().Add(3 * time.Second)
	notified := false
	for time.Now().Before(deadline) {
		if err := repo.PublishTaskAvailable(context.Background()); err != nil {
			t.Fatalf("PublishTaskAvailable: %v", err)
		}
		select {
		case <-wakes:
			notified = true
		case <-time.After(100 * time.Millisecond):
		}
		if notified {
			break
		}
	}
	if !notified {
		t.Fatal("listener did not receive pg_notify wakeup")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ListenTaskAvailable: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("listener did not stop after context cancellation")
	}
}
