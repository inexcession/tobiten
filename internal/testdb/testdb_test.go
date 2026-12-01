package testdb_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/inexcession/tobiten/internal/storage/postgres/migrations"
	"github.com/inexcession/tobiten/internal/testdb"
)

func TestMain(m *testing.M) {
	os.Exit(testdb.Run(m))
}

// TestWriteAndReadRow satisfies the M1-T28.2 acceptance criterion:
// "One test writes and reads a row through pgx against the harness, locally and in CI."
func TestWriteAndReadRow(t *testing.T) {
	db := testdb.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. Create a table.
	_, err := db.Exec(ctx, `
		CREATE TABLE test_harness_records (
			id TEXT PRIMARY KEY,
			title TEXT NOT NULL,
			page_count INT NOT NULL,
			created_at TIMESTAMPTZ NOT NULL
		);
	`)
	if err != nil {
		t.Fatalf("failed to create table: %v", err)
	}

	// 2. Insert a row using pgx parameter binding.
	const (
		expectedID    = "vol_01j7bcx8y9z0123456789abcde"
		expectedTitle = "One Piece, Vol. 1"
		expectedPages = 208
	)
	expectedTime := time.Date(2026, time.November, 10, 12, 0, 0, 0, time.UTC)

	_, err = db.Exec(ctx, `
		INSERT INTO test_harness_records (id, title, page_count, created_at)
		VALUES ($1, $2, $3, $4);
	`, expectedID, expectedTitle, expectedPages, expectedTime)
	if err != nil {
		t.Fatalf("failed to insert row: %v", err)
	}

	// 3. Read the row back through pgx.
	var (
		actualID    string
		actualTitle string
		actualPages int
		actualTime  time.Time
	)
	err = db.QueryRow(ctx, `
		SELECT id, title, page_count, created_at
		FROM test_harness_records
		WHERE id = $1;
	`, expectedID).Scan(&actualID, &actualTitle, &actualPages, &actualTime)
	if err != nil {
		t.Fatalf("failed to query row: %v", err)
	}

	// 4. Validate fields.
	if actualID != expectedID {
		t.Errorf("expected id %q, got %q", expectedID, actualID)
	}
	if actualTitle != expectedTitle {
		t.Errorf("expected title %q, got %q", expectedTitle, actualTitle)
	}
	if actualPages != expectedPages {
		t.Errorf("expected page_count %d, got %d", expectedPages, actualPages)
	}
	if !actualTime.Equal(expectedTime) {
		t.Errorf("expected created_at %v, got %v", expectedTime, actualTime)
	}
}

func TestPostgresVersion(t *testing.T) {
	db := testdb.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var (
		serverVersionNum int
		versionString    string
	)
	err := db.QueryRow(ctx, "SELECT current_setting('server_version_num')::int, version()").
		Scan(&serverVersionNum, &versionString)
	if err != nil {
		t.Fatalf("failed to query postgres version: %v", err)
	}

	// PostgreSQL 18+ is required by ADR-0001 and M1-T28.2.
	if serverVersionNum < 180000 {
		t.Fatalf("PostgreSQL 18+ required (server_version_num >= 180000), but server reported %d (%s)", serverVersionNum, versionString)
	}
	t.Logf("Verified PostgreSQL version: %s (server_version_num: %d)", versionString, serverVersionNum)
}

func TestFreshDatabaseIsolation(t *testing.T) {
	db1 := testdb.New(t)
	db2 := testdb.New(t)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if db1.Name == db2.Name {
		t.Fatalf("expected distinct database names, but got %q for both", db1.Name)
	}

	// Create table in db1 only.
	_, err := db1.Exec(ctx, "CREATE TABLE db1_only_table (id TEXT PRIMARY KEY);")
	if err != nil {
		t.Fatalf("failed to create table in db1: %v", err)
	}

	// Verify table does not exist in db2.
	exists := testdb.QueryVal[bool](ctx, t, db2, `
		SELECT EXISTS (
			SELECT FROM information_schema.tables 
			WHERE table_name = 'db1_only_table'
		);
	`)
	if exists {
		t.Fatal("expected db1_only_table to NOT exist in isolated db2, but it was found")
	}
}

func TestNewPackageDB(t *testing.T) {
	pkgDB, cleanup, err := testdb.NewPackageDB()
	if err != nil {
		t.Fatalf("NewPackageDB failed: %v", err)
	}
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	one := testdb.QueryVal[int](ctx, t, pkgDB, "SELECT 1")
	if one != 1 {
		t.Fatalf("expected 1, got %d", one)
	}
}

type fatalCaptureTB struct {
	testing.TB
	helped  bool
	message string
}

func (tb *fatalCaptureTB) Helper() {
	tb.helped = true
}

func (tb *fatalCaptureTB) Fatalf(format string, args ...any) {
	tb.message = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

func TestQueryVal(t *testing.T) {
	db := testdb.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	gotSum := testdb.QueryVal[int](ctx, t, db, "SELECT $1::int + $2::int", 19, 23)
	if gotSum != 42 {
		t.Fatalf("expected sum 42, got %d", gotSum)
	}

	gotText := testdb.QueryVal[string](ctx, t, db.Pool, "SELECT $1::text", "tobiten")
	if gotText != "tobiten" {
		t.Fatalf("expected %q, got %q", "tobiten", gotText)
	}

	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	gotInTx := testdb.QueryVal[bool](ctx, t, tx, "SELECT TRUE")
	if !gotInTx {
		t.Fatal("expected TRUE inside transaction")
	}

	const failingQuery = "SELECT missing_column FROM nonexistent_table_for_queryval_test"
	recorder := &fatalCaptureTB{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = testdb.QueryVal[int](ctx, recorder, db, failingQuery)
	}()
	<-done

	if !recorder.helped {
		t.Error("expected QueryVal to call t.Helper()")
	}
	if !strings.Contains(recorder.message, failingQuery) {
		t.Fatalf("expected failure message to identify failing query %q, got %q", failingQuery, recorder.message)
	}

	// QueryVal must honor the caller's ctx even when t.Context() is still live.
	cancelledCtx, cancelQuery := context.WithCancel(ctx)
	cancelQuery()
	const cancelledQuery = "SELECT 1"
	cancelRecorder := &fatalCaptureTB{TB: t}
	cancelDone := make(chan struct{})
	go func() {
		defer close(cancelDone)
		_ = testdb.QueryVal[int](cancelledCtx, cancelRecorder, db, cancelledQuery)
	}()
	<-cancelDone

	if !cancelRecorder.helped {
		t.Error("expected QueryVal to call t.Helper() on cancelled caller context")
	}
	if !strings.Contains(cancelRecorder.message, cancelledQuery) || !strings.Contains(cancelRecorder.message, context.Canceled.Error()) {
		t.Fatalf("expected cancelled context failure for %q with context.Canceled, got %q", cancelledQuery, cancelRecorder.message)
	}
}

func TestNewMigrated(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	coreMigs, err := migrations.Collect(migrations.CoreFS)
	if err != nil {
		t.Fatalf("Collect(CoreFS) failed: %v", err)
	}
	applied, err := migrations.Applied(ctx, db)
	if err != nil {
		t.Fatalf("Applied failed: %v", err)
	}
	if len(applied) != len(coreMigs) {
		t.Fatalf("expected %d applied migrations, got %d", len(coreMigs), len(applied))
	}

	migCount := testdb.QueryVal[int](ctx, t, db, "SELECT COUNT(*) FROM schema_migrations")
	if migCount != len(coreMigs) {
		t.Fatalf("expected %d rows in schema_migrations, got %d", len(coreMigs), migCount)
	}
	usersExists := testdb.QueryVal[bool](ctx, t, db, `
		SELECT EXISTS (
			SELECT FROM information_schema.tables
			WHERE table_schema = 'public' AND table_name = 'users'
		)
	`)
	if !usersExists {
		t.Fatal("expected migrated database to contain users table")
	}
}

type staticCountRow int

func (r staticCountRow) Scan(dest ...any) error {
	if len(dest) != 1 {
		return fmt.Errorf("unexpected dest len %d", len(dest))
	}
	ptr, ok := dest[0].(*int)
	if !ok {
		return fmt.Errorf("unexpected dest type %T", dest[0])
	}
	*ptr = int(r)
	return nil
}

type staticCountQuerier int

func (q staticCountQuerier) QueryRow(context.Context, string, ...any) pgx.Row {
	return staticCountRow(q)
}

func TestWaitForLockWaiter(t *testing.T) {
	db := testdb.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	if err := testdb.WaitForLockWaiter(ctx, db, "", 0, nil); err == nil {
		t.Fatal("expected error for minWaiters=0")
	}
	if err := testdb.WaitForExactLockWaiter(ctx, db, "", 0, nil); err == nil {
		t.Fatal("expected error for exactWaiters=0")
	}

	// Early exit channel short-circuits before timeout.
	exited := make(chan struct{})
	close(exited)
	if err := testdb.WaitForLockWaiter(ctx, db, "", 1, exited); err == nil {
		t.Fatal("expected error when exited channel is already closed")
	}
	if err := testdb.WaitForExactLockWaiter(ctx, db, "", 1, exited); err == nil {
		t.Fatal("expected error for exact waiter when exited channel is already closed")
	}

	// Deadline expires cleanly when no lock waiter exists.
	shortCtx, shortCancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer shortCancel()
	if err := testdb.WaitForLockWaiter(shortCtx, db, "wait_event = 'advisory'", 1, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded without waiters, got %v", err)
	}

	// Minimum matching accepts excess waiters (3 >= 2), while exact matching rejects them (3 != 2).
	if err := testdb.WaitForLockWaiter(ctx, staticCountQuerier(3), "wait_event = 'advisory'", 2, nil); err != nil {
		t.Fatalf("WaitForLockWaiter(minWaiters=2, count=3): %v", err)
	}
	excessCtx, cancelExcess := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancelExcess()
	if err := testdb.WaitForExactLockWaiter(excessCtx, staticCountQuerier(3), "wait_event = 'advisory'", 2, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded for WaitForExactLockWaiter(exactWaiters=2, count=3), got %v", err)
	}

	// Real advisory lock contention with predicate and minWaiters=2 / exactWaiters=2.
	const lockKey int64 = 99112233
	holderTx, err := db.Begin(ctx)
	if err != nil {
		t.Fatalf("begin holder tx: %v", err)
	}

	var wg sync.WaitGroup
	waiterCtx, cancelWaiters := context.WithCancel(ctx)
	// Defers run LIFO: cancel waiter context, rollback holder lock, then join all waiters on any exit.
	defer wg.Wait()
	defer func() { _ = holderTx.Rollback(context.Background()) }()
	defer cancelWaiters()

	if _, err := holderTx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", lockKey); err != nil {
		t.Fatalf("acquire advisory lock: %v", err)
	}

	waiter1Done := make(chan struct{})
	waiter2Done := make(chan struct{})
	startWaiter := func(done chan struct{}) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer close(done)
			tx, txErr := db.Begin(waiterCtx)
			if txErr != nil {
				if !errors.Is(txErr, context.Canceled) {
					t.Errorf("begin waiter tx: %v", txErr)
				}
				return
			}
			defer func() { _ = tx.Rollback(context.Background()) }()
			if _, execErr := tx.Exec(waiterCtx, "SELECT pg_advisory_xact_lock($1)", lockKey); execErr != nil && !errors.Is(execErr, context.Canceled) {
				t.Errorf("waiter advisory lock: %v", execErr)
			}
		}()
	}

	startWaiter(waiter1Done)
	wait1Ctx, cancelWait1 := context.WithTimeout(ctx, 5*time.Second)
	defer cancelWait1()
	if err := testdb.WaitForLockWaiter(wait1Ctx, db, "wait_event = 'advisory'", 1, waiter1Done); err != nil {
		t.Fatalf("WaitForLockWaiter(minWaiters=1): %v", err)
	}

	// Only 1 waiter exists so minWaiters=2 must time out.
	onlyOneCtx, cancelOnlyOne := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancelOnlyOne()
	if err := testdb.WaitForLockWaiter(onlyOneCtx, db, "wait_event = 'advisory'", 2, waiter1Done); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded for minWaiters=2 with 1 waiter, got %v", err)
	}

	startWaiter(waiter2Done)
	wait2Ctx, cancelWait2 := context.WithTimeout(ctx, 5*time.Second)
	defer cancelWait2()
	if err := testdb.WaitForExactLockWaiter(wait2Ctx, db, "wait_event = 'advisory'", 2, waiter2Done); err != nil {
		t.Fatalf("WaitForExactLockWaiter(exactWaiters=2): %v", err)
	}
	gotCount, err := testdb.CountLockWaiters(ctx, db, "wait_event = $1", "advisory")
	if err != nil || gotCount != 2 {
		t.Fatalf("CountLockWaiters = (%d, %v), want (2, nil)", gotCount, err)
	}

	if err := holderTx.Rollback(ctx); err != nil {
		t.Fatalf("rollback holder tx: %v", err)
	}
	wg.Wait()
}
