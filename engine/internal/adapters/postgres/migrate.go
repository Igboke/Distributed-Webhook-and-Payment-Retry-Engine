package postgres

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"fmt"
	"io/fs"
	"log/slog"
	"path"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Migration files are embedded into the binary so the same image can run `migrate`
// anywhere without shipping loose SQL files.
//
//go:embed migrations/*.sql
var migrationFS embed.FS

// migrationAdvisoryLockKey serialises concurrent migrators (e.g. two API instances
// starting at once). It is an arbitrary constant scoped to this application.
const migrationAdvisoryLockKey int64 = 0x776562686f6f6b31 // "webhook1"

var migrationNamePattern = regexp.MustCompile(`^[0-9]{4}_[a-z0-9_]+$`)

// Migration is one forward-only SQL file.
type Migration struct {
	Version  string // filename without .sql, e.g. "0001_init"
	Checksum string // SHA-256 hex of the file contents
	SQL      string
}

// loadMigrations reads and validates all embedded migrations in version order.
func loadMigrations() ([]Migration, error) {
	entries, err := fs.ReadDir(migrationFS, "migrations")
	if err != nil {
		return nil, fmt.Errorf("read embedded migrations: %w", err)
	}
	migrations := make([]Migration, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		version := strings.TrimSuffix(entry.Name(), ".sql")
		if !migrationNamePattern.MatchString(version) {
			return nil, fmt.Errorf("migration file %q must match NNNN_lowercase_name.sql", entry.Name())
		}
		content, err := migrationFS.ReadFile(path.Join("migrations", entry.Name()))
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", entry.Name(), err)
		}
		sum := sha256.Sum256(content)
		migrations = append(migrations, Migration{
			Version:  version,
			Checksum: hex.EncodeToString(sum[:]),
			SQL:      string(content),
		})
	}
	sort.Slice(migrations, func(i, j int) bool { return migrations[i].Version < migrations[j].Version })
	if len(migrations) == 0 {
		return nil, fmt.Errorf("no embedded migrations found")
	}
	return migrations, nil
}

// Migrate applies every embedded migration that is not yet recorded in
// schema_migrations, in version order. Properties:
//
//   - Concurrency-safe: a session-level PostgreSQL advisory lock is held on a dedicated
//     connection for the whole run, so two migrators cannot apply the same file twice.
//   - Atomic per file: each migration and its schema_migrations row run inside one
//     explicit transaction (BEGIN … COMMIT over the simple protocol).
//   - Drift-detecting: if an already-applied migration's checksum differs from the
//     embedded file, Migrate fails instead of silently continuing.
//   - Forward-only: applied files are never edited or rolled back automatically.
func Migrate(ctx context.Context, pool *pgxpool.Pool, logger *slog.Logger) error {
	if pool == nil {
		return fmt.Errorf("postgres: pool is required for migrations")
	}
	if logger == nil {
		logger = slog.Default()
	}
	migrations, err := loadMigrations()
	if err != nil {
		return err
	}

	// Hold the advisory lock on one dedicated connection; all DDL runs on that connection.
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire migration connection: %w", err)
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrationAdvisoryLockKey); err != nil {
		return fmt.Errorf("acquire migration advisory lock: %w", err)
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, _ = conn.Exec(unlockCtx, `SELECT pg_advisory_unlock($1)`, migrationAdvisoryLockKey)
	}()

	if _, err := conn.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version    TEXT PRIMARY KEY,
			checksum   TEXT NOT NULL,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`); err != nil {
		return fmt.Errorf("ensure schema_migrations table: %w", err)
	}

	applied := map[string]string{}
	rows, err := conn.Query(ctx, `SELECT version, checksum FROM schema_migrations`)
	if err != nil {
		return fmt.Errorf("read applied migrations: %w", err)
	}
	for rows.Next() {
		var version, checksum string
		if err := rows.Scan(&version, &checksum); err != nil {
			rows.Close()
			return fmt.Errorf("scan applied migration: %w", err)
		}
		applied[version] = checksum
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate applied migrations: %w", err)
	}

	pgConn := conn.Conn()
	newlyApplied := 0
	for _, m := range migrations {
		if existing, ok := applied[m.Version]; ok {
			if existing != m.Checksum {
				return fmt.Errorf("migration %s was modified after it was applied (checksum drift: recorded %s, embedded %s)", m.Version, existing, m.Checksum)
			}
			continue
		}

		// version and checksum are validated hex/name strings, so interpolation is safe;
		// the simple protocol cannot bind parameters and lets us run the whole file plus
		// its bookkeeping row as one transaction.
		script := "BEGIN;\n" + m.SQL + "\n;\n" +
			"INSERT INTO schema_migrations (version, checksum) VALUES ('" + m.Version + "', '" + m.Checksum + "');\n" +
			"COMMIT;"
		if _, err := pgConn.Exec(ctx, script); err != nil {
			rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			_, _ = pgConn.Exec(rollbackCtx, "ROLLBACK")
			cancel()
			return fmt.Errorf("apply migration %s: %w", m.Version, err)
		}
		newlyApplied++
		logger.Info("migration applied", "version", m.Version, "checksum", m.Checksum[:12])
	}

	logger.Info("migrations up to date", "total", len(migrations), "newly_applied", newlyApplied)
	return nil
}
