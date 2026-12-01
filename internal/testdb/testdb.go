package testdb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/inexcession/tobiten/internal/storage/postgres/migrations"
)

// RowQuerier is satisfied by *TestDB, *pgxpool.Pool, *pgx.Conn, pgx.Tx, and migrations.DB.
type RowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// QueryVal executes a query expected to return a single row with a single column
// and scans the result into T, failing the test with the query text on error.
func QueryVal[T any](ctx context.Context, t testing.TB, db RowQuerier, query string, args ...any) T {
	t.Helper()
	var val T
	if err := db.QueryRow(ctx, query, args...).Scan(&val); err != nil {
		t.Fatalf("testdb.QueryVal(%q): %v", query, err)
	}
	return val
}

// NewMigrated provisions a fresh, isolated PostgreSQL 18 database and applies
// all core migrations (migrations.CoreFS).
func NewMigrated(t testing.TB) *TestDB {
	t.Helper()
	db := New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := migrations.RunFS(ctx, db, migrations.CoreFS); err != nil {
		t.Fatalf("testdb.NewMigrated: applying core migrations: %v", err)
	}
	return db
}

// WaitForLockWaiter polls pg_stat_activity until at least minWaiters active sessions
// in the current database are waiting on a heavyweight lock matching extraPredicate,
// or until exited closes or ctx is cancelled.
func WaitForLockWaiter(ctx context.Context, db RowQuerier, extraPredicate string, minWaiters int, exited <-chan struct{}) error {
	return waitForLockWaiterCount(ctx, db, extraPredicate, minWaiters, false, exited)
}

// WaitForExactLockWaiter polls pg_stat_activity until exactly exactWaiters active sessions
// in the current database are waiting on a heavyweight lock matching extraPredicate,
// or until exited closes or ctx is cancelled.
func WaitForExactLockWaiter(ctx context.Context, db RowQuerier, extraPredicate string, exactWaiters int, exited <-chan struct{}) error {
	return waitForLockWaiterCount(ctx, db, extraPredicate, exactWaiters, true, exited)
}

// CountLockWaiters returns the number of active sessions in the current database
// waiting on a heavyweight lock matching extraPredicate.
func CountLockWaiters(ctx context.Context, db RowQuerier, extraPredicate string, args ...any) (int, error) {
	query := `
		SELECT COUNT(*)
		FROM pg_stat_activity
		WHERE datname = current_database()
		  AND pid <> pg_backend_pid()
		  AND state = 'active'
		  AND wait_event_type = 'Lock'`
	if trimmed := strings.TrimSpace(extraPredicate); trimmed != "" {
		query += "\n\t\t  AND (" + trimmed + ")"
	}

	var count int
	if err := db.QueryRow(ctx, query, args...).Scan(&count); err != nil {
		return 0, fmt.Errorf("polling pg_stat_activity for lock waiter: %w", err)
	}
	return count, nil
}

func waitForLockWaiterCount(ctx context.Context, db RowQuerier, extraPredicate string, wantWaiters int, exact bool, exited <-chan struct{}) error {
	if wantWaiters < 1 {
		return fmt.Errorf("testdb.WaitForLockWaiter: wantWaiters must be >= 1, got %d", wantWaiters)
	}

	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()

	var lastCount int
	for {
		select {
		case <-exited:
			return errors.New("waiting operation exited before blocking on lock")
		case <-ctx.Done():
			return fmt.Errorf("waiting for lock waiter (want=%d, exact=%t, last=%d): %w", wantWaiters, exact, lastCount, ctx.Err())
		default:
		}

		var err error
		lastCount, err = CountLockWaiters(ctx, db, extraPredicate)
		if err != nil {
			return err
		}
		if (exact && lastCount == wantWaiters) || (!exact && lastCount >= wantWaiters) {
			return nil
		}

		select {
		case <-exited:
			return errors.New("waiting operation exited before blocking on lock")
		case <-ctx.Done():
			return fmt.Errorf("waiting for lock waiter (want=%d, exact=%t, last=%d): %w", wantWaiters, exact, lastCount, ctx.Err())
		case <-ticker.C:
		}
	}
}

// TestDB represents an isolated, fresh PostgreSQL 18 test database.
type TestDB struct {
	// Pool is the connection pool to the isolated test database.
	Pool *pgxpool.Pool
	// URL is the connection string URL for the isolated test database.
	URL string
	// Name is the unique name of the isolated test database.
	Name string
}

// Exec executes a SQL statement using the database connection pool.
func (db *TestDB) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	return db.Pool.Exec(ctx, sql, arguments...)
}

// Begin starts a transaction using the database connection pool.
func (db *TestDB) Begin(ctx context.Context) (pgx.Tx, error) {
	return db.Pool.Begin(ctx)
}

// Query executes a query that returns rows using the database connection pool.
func (db *TestDB) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return db.Pool.Query(ctx, sql, args...)
}

// QueryRow executes a query that is expected to return at most one row.
func (db *TestDB) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return db.Pool.QueryRow(ctx, sql, args...)
}

// Close closes the test database connection pool.
func (db *TestDB) Close() {
	if db.Pool != nil {
		db.Pool.Close()
	}
}

// New provisions a fresh, isolated PostgreSQL 18 database for the calling test.
// It automatically handles startup (using system binaries discovered via TOBITEN_PG_BIN
// or MacPorts, or an existing TOBITEN_TEST_DATABASE_URL).
// When the test finishes, the database is dropped and resources are cleaned up.
// If not running under Run(m), the PostgreSQL server is stopped after the test completes.
func New(t testing.TB) *TestDB {
	t.Helper()

	srv, err := getOrStartServer(false)
	if err != nil {
		t.Fatalf("testdb: failed to initialize PostgreSQL server: %v", err)
	}

	globalMu.Lock()
	srv.activeTests++
	managed := srv.managedByM
	globalMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	dbName, targetURL, err := srv.createFreshDB(ctx)
	if err != nil {
		t.Fatalf("testdb: failed to create fresh test database: %v", err)
	}

	poolCfg, err := pgxpool.ParseConfig(targetURL)
	if err != nil {
		_ = srv.dropDB(context.Background(), dbName)
		t.Fatalf("testdb: failed to parse test pool config: %v", err)
	}
	poolCfg.MaxConns = 10

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		_ = srv.dropDB(context.Background(), dbName)
		t.Fatalf("testdb: failed to connect to fresh test database %q: %v", dbName, err)
	}

	testDB := &TestDB{
		Pool: pool,
		URL:  targetURL,
		Name: dbName,
	}

	t.Cleanup(func() {
		testDB.Close()

		dropCtx, dropCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer dropCancel()
		_ = srv.dropDB(dropCtx, dbName)

		globalMu.Lock()
		srv.activeTests--
		shouldStop := srv.activeTests == 0 && !managed
		globalMu.Unlock()

		if shouldStop {
			Stop()
		}
	})

	return testDB
}

// NewPackageDB provisions a fresh database scoped to a package test suite (e.g. for TestMain).
// The caller is responsible for invoking the returned cleanup function when the package tests finish.
func NewPackageDB() (*TestDB, func(), error) {
	srv, err := getOrStartServer(true)
	if err != nil {
		return nil, nil, fmt.Errorf("testdb: failed to initialize PostgreSQL server: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	dbName, targetURL, err := srv.createFreshDB(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("testdb: failed to create fresh test database: %w", err)
	}

	poolCfg, err := pgxpool.ParseConfig(targetURL)
	if err != nil {
		_ = srv.dropDB(context.Background(), dbName)
		return nil, nil, fmt.Errorf("testdb: failed to parse test pool config: %w", err)
	}
	poolCfg.MaxConns = 10

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		_ = srv.dropDB(context.Background(), dbName)
		return nil, nil, fmt.Errorf("testdb: failed to connect to fresh test database %q: %w", dbName, err)
	}

	testDB := &TestDB{
		Pool: pool,
		URL:  targetURL,
		Name: dbName,
	}

	cleanup := func() {
		testDB.Close()
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer dropCancel()
		_ = srv.dropDB(dropCtx, dbName)
	}

	return testDB, cleanup, nil
}

// Run manages the lifecycle of the PostgreSQL 18 server for a test package via TestMain.
// It starts the server when needed, runs the test suite m.Run(), and guarantees that
// the PostgreSQL server is stopped and all temporary resources are cleaned up before returning.
func Run(m *testing.M) int {
	_, _ = getOrStartServer(true)
	defer Stop()
	return m.Run()
}

// Stop shuts down any running managed PostgreSQL test server, removes temporary directories,
// and resets the global server state. It is safe to call multiple times.
func Stop() {
	globalMu.Lock()
	srv := currentServer
	currentServer = nil
	globalMu.Unlock()

	if srv != nil {
		srv.stop()
	}
}
