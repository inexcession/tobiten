package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type stubTxBeginner struct {
	DBTX
	beginFn func(ctx context.Context) (pgx.Tx, error)
}

func (b *stubTxBeginner) Begin(ctx context.Context) (pgx.Tx, error) {
	return b.beginFn(ctx)
}

type stubReadCommittedBeginner struct {
	stubTxBeginner
	beginTxFn func(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error)
}

func (b *stubReadCommittedBeginner) BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error) {
	return b.beginTxFn(ctx, txOptions)
}

type stubPgxTx struct {
	pgx.Tx
	execSQLs       []string
	execErr        error
	onExec         func()
	commitErr      error
	rollbackErr    error
	commitCalls    int
	rollbackCalls  int
	rollbackCtxErr error
}

func (t *stubPgxTx) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	t.execSQLs = append(t.execSQLs, sql)
	if t.onExec != nil {
		t.onExec()
	}
	if t.execErr != nil {
		return pgconn.CommandTag{}, t.execErr
	}
	return pgconn.NewCommandTag("SET"), nil
}

func (t *stubPgxTx) Commit(_ context.Context) error {
	t.commitCalls++
	return t.commitErr
}

func (t *stubPgxTx) Rollback(ctx context.Context) error {
	t.rollbackCalls++
	t.rollbackCtxErr = ctx.Err()
	return t.rollbackErr
}

func TestRunReadCommittedTx_NilDB(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := runReadCommittedTx(ctx, nil, "test", func(pgx.Tx, *Queries) error {
		t.Fatal("callback must not run when db is nil")
		return nil
	})
	if err == nil || errors.Is(err, context.Canceled) {
		t.Fatalf("expected nil-db error before ctx check, got %v", err)
	}
}

func TestRunReadCommittedTx_PreCancelledContextDoesNotBegin(t *testing.T) {
	t.Parallel()

	beginCalls := 0
	beginTxCalls := 0
	db := &stubReadCommittedBeginner{
		stubTxBeginner: stubTxBeginner{
			beginFn: func(context.Context) (pgx.Tx, error) {
				beginCalls++
				return &stubPgxTx{}, nil
			},
		},
		beginTxFn: func(context.Context, pgx.TxOptions) (pgx.Tx, error) {
			beginTxCalls++
			return &stubPgxTx{}, nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := runReadCommittedTx(ctx, db, "cancelled", func(pgx.Tx, *Queries) error {
		t.Fatal("callback must not run when context is already cancelled")
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if beginCalls != 0 || beginTxCalls != 0 {
		t.Fatalf("expected no begin call on pre-cancelled context, got Begin=%d BeginTx=%d", beginCalls, beginTxCalls)
	}
}

func TestRunReadCommittedTx_BeginTxHappyPath(t *testing.T) {
	t.Parallel()

	tx := &stubPgxTx{}
	var gotOpts pgx.TxOptions
	beginCalls := 0
	beginTxCalls := 0
	db := &stubReadCommittedBeginner{
		stubTxBeginner: stubTxBeginner{
			beginFn: func(context.Context) (pgx.Tx, error) {
				beginCalls++
				return tx, nil
			},
		},
		beginTxFn: func(_ context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
			beginTxCalls++
			gotOpts = opts
			return tx, nil
		},
	}

	callbackRan := false
	err := runReadCommittedTx(context.Background(), db, "enqueue", func(gotTx pgx.Tx, q *Queries) error {
		callbackRan = true
		if gotTx != tx {
			t.Fatalf("got unexpected tx %v", gotTx)
		}
		if q == nil {
			t.Fatal("expected non-nil *Queries")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !callbackRan {
		t.Fatal("expected callback to run")
	}
	if beginTxCalls != 1 || beginCalls != 0 {
		t.Fatalf("expected BeginTx=1 Begin=0, got BeginTx=%d Begin=%d", beginTxCalls, beginCalls)
	}
	if gotOpts.IsoLevel != pgx.ReadCommitted {
		t.Fatalf("got isolation %q, want %q", gotOpts.IsoLevel, pgx.ReadCommitted)
	}
	if len(tx.execSQLs) != 0 {
		t.Fatalf("unexpected SQL fallback calls: %v", tx.execSQLs)
	}
	if tx.commitCalls != 1 || tx.rollbackCalls != 0 {
		t.Fatalf("expected commit=1 rollback=0, got commit=%d rollback=%d", tx.commitCalls, tx.rollbackCalls)
	}
}

func TestRunReadCommittedTx_SQLFallbackAndIsolationError(t *testing.T) {
	t.Parallel()

	t.Run("sets isolation via SQL", func(t *testing.T) {
		t.Parallel()

		tx := &stubPgxTx{}
		db := &stubTxBeginner{
			beginFn: func(context.Context) (pgx.Tx, error) {
				return tx, nil
			},
		}

		err := runReadCommittedTx(context.Background(), db, "fallback", func(gotTx pgx.Tx, _ *Queries) error {
			if gotTx != tx {
				t.Fatalf("got unexpected tx %v", gotTx)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(tx.execSQLs) != 1 || tx.execSQLs[0] != "SET TRANSACTION ISOLATION LEVEL READ COMMITTED" {
			t.Fatalf("unexpected fallback SQLs: %v", tx.execSQLs)
		}
		if tx.commitCalls != 1 || tx.rollbackCalls != 0 {
			t.Fatalf("expected commit=1 rollback=0, got commit=%d rollback=%d", tx.commitCalls, tx.rollbackCalls)
		}
	})

	t.Run("rolls back on isolation failure", func(t *testing.T) {
		t.Parallel()

		isoErr := errors.New("set isolation failed")
		tx := &stubPgxTx{execErr: isoErr}
		db := &stubTxBeginner{
			beginFn: func(context.Context) (pgx.Tx, error) {
				return tx, nil
			},
		}

		err := runReadCommittedTx(context.Background(), db, "fallback", func(pgx.Tx, *Queries) error {
			t.Fatal("callback must not run after isolation failure")
			return nil
		})
		if !errors.Is(err, isoErr) {
			t.Fatalf("expected error wrapping %v, got %v", isoErr, err)
		}
		if tx.rollbackCalls != 1 || tx.commitCalls != 0 {
			t.Fatalf("expected rollback=1 commit=0, got rollback=%d commit=%d", tx.rollbackCalls, tx.commitCalls)
		}
	})

	t.Run("joins rollback failure with isolation error using detached context", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(context.Background())
		isoErr := errors.New("set isolation failed")
		rbErr := errors.New("fallback rollback failed")
		tx := &stubPgxTx{
			execErr:     isoErr,
			rollbackErr: rbErr,
			onExec:      cancel,
		}
		db := &stubTxBeginner{
			beginFn: func(context.Context) (pgx.Tx, error) {
				return tx, nil
			},
		}

		err := runReadCommittedTx(ctx, db, "fallback", func(pgx.Tx, *Queries) error {
			t.Fatal("callback must not run after isolation failure")
			return nil
		})
		if !errors.Is(err, isoErr) {
			t.Fatalf("expected error wrapping %v, got %v", isoErr, err)
		}
		if !errors.Is(err, rbErr) {
			t.Fatalf("expected error wrapping %v, got %v", rbErr, err)
		}
		if tx.rollbackCalls != 1 || tx.commitCalls != 0 {
			t.Fatalf("expected rollback=1 commit=0, got rollback=%d commit=%d", tx.rollbackCalls, tx.commitCalls)
		}
		if tx.rollbackCtxErr != nil {
			t.Fatalf("expected detached rollback context, got ctx.Err()=%v", tx.rollbackCtxErr)
		}
	})

	t.Run("ignores ErrTxClosed during isolation failure cleanup", func(t *testing.T) {
		t.Parallel()

		isoErr := errors.New("set isolation failed")
		tx := &stubPgxTx{
			execErr:     isoErr,
			rollbackErr: pgx.ErrTxClosed,
		}
		db := &stubTxBeginner{
			beginFn: func(context.Context) (pgx.Tx, error) {
				return tx, nil
			},
		}

		err := runReadCommittedTx(context.Background(), db, "fallback", func(pgx.Tx, *Queries) error {
			t.Fatal("callback must not run after isolation failure")
			return nil
		})
		if !errors.Is(err, isoErr) {
			t.Fatalf("expected error wrapping %v, got %v", isoErr, err)
		}
		if errors.Is(err, pgx.ErrTxClosed) {
			t.Fatalf("expected pgx.ErrTxClosed not to be joined, got %v", err)
		}
		if tx.rollbackCalls != 1 || tx.commitCalls != 0 {
			t.Fatalf("expected rollback=1 commit=0, got rollback=%d commit=%d", tx.rollbackCalls, tx.commitCalls)
		}
	})
}

func TestRunReadCommittedTx_JoinsRollbackFailureWithOriginalError(t *testing.T) {
	t.Parallel()

	t.Run("callback error and rollback failure", func(t *testing.T) {
		t.Parallel()

		origErr := errors.New("callback failed")
		rbErr := errors.New("rollback failed")
		tx := &stubPgxTx{rollbackErr: rbErr}
		db := &stubReadCommittedBeginner{
			beginTxFn: func(context.Context, pgx.TxOptions) (pgx.Tx, error) {
				return tx, nil
			},
		}

		ctx, cancel := context.WithCancel(context.Background())
		err := runReadCommittedTx(ctx, db, "job", func(pgx.Tx, *Queries) error {
			cancel()
			return origErr
		})
		if !errors.Is(err, origErr) {
			t.Fatalf("expected error to wrap original error %v, got %v", origErr, err)
		}
		if !errors.Is(err, rbErr) {
			t.Fatalf("expected error to wrap rollback error %v, got %v", rbErr, err)
		}
		if tx.commitCalls != 0 || tx.rollbackCalls != 1 {
			t.Fatalf("expected commit=0 rollback=1, got commit=%d rollback=%d", tx.commitCalls, tx.rollbackCalls)
		}
		if tx.rollbackCtxErr != nil {
			t.Fatalf("expected detached rollback context, got ctx.Err()=%v", tx.rollbackCtxErr)
		}
	})

	t.Run("commit error and rollback failure", func(t *testing.T) {
		t.Parallel()

		commitErr := errors.New("commit failed")
		rbErr := errors.New("rollback failed")
		tx := &stubPgxTx{commitErr: commitErr, rollbackErr: rbErr}
		db := &stubReadCommittedBeginner{
			beginTxFn: func(context.Context, pgx.TxOptions) (pgx.Tx, error) {
				return tx, nil
			},
		}

		err := runReadCommittedTx(context.Background(), db, "event", func(pgx.Tx, *Queries) error {
			return nil
		})
		if !errors.Is(err, commitErr) {
			t.Fatalf("expected error to wrap commit error %v, got %v", commitErr, err)
		}
		if !errors.Is(err, rbErr) {
			t.Fatalf("expected error to wrap rollback error %v, got %v", rbErr, err)
		}
		if tx.commitCalls != 1 || tx.rollbackCalls != 1 {
			t.Fatalf("expected commit=1 rollback=1, got commit=%d rollback=%d", tx.commitCalls, tx.rollbackCalls)
		}
	})

	t.Run("commit error on top-level tx closed on rollback preserves commit error", func(t *testing.T) {
		t.Parallel()

		commitErr := errors.New("commit failed")
		tx := &stubPgxTx{commitErr: commitErr, rollbackErr: pgx.ErrTxClosed}
		db := &stubReadCommittedBeginner{
			beginTxFn: func(context.Context, pgx.TxOptions) (pgx.Tx, error) {
				return tx, nil
			},
		}

		err := runReadCommittedTx(context.Background(), db, "event", func(pgx.Tx, *Queries) error {
			return nil
		})
		if !errors.Is(err, commitErr) {
			t.Fatalf("expected error to wrap commit error %v, got %v", commitErr, err)
		}
		if errors.Is(err, pgx.ErrTxClosed) {
			t.Fatalf("expected pgx.ErrTxClosed not to be joined for top-level tx, got %v", err)
		}
		if strings.Contains(err.Error(), "savepoint") {
			t.Fatalf("expected no savepoint error message for top-level tx, got %v", err)
		}
		if tx.commitCalls != 1 || tx.rollbackCalls != 1 {
			t.Fatalf("expected commit=1 rollback=1, got commit=%d rollback=%d", tx.commitCalls, tx.rollbackCalls)
		}
	})
}

func TestRunTxWithOptions_NestedSavepointClosedCleanupAbortsParent(t *testing.T) {
	t.Parallel()

	commitErr := errors.New("release savepoint failed")
	parentTx := &stubPgxTx{}
	parentScope := &txScope{tx: parentTx}
	childTx := &stubPgxTx{commitErr: commitErr, rollbackErr: pgx.ErrTxClosed}
	db := &stubTxBeginner{
		beginFn: func(context.Context) (pgx.Tx, error) {
			return childTx, nil
		},
	}

	err := runTxWithOptions(context.Background(), db, parentScope, "storage", txModeDefault, func(*txScope) error {
		return nil
	})
	if !errors.Is(err, commitErr) {
		t.Fatalf("expected error to wrap commit error %v, got %v", commitErr, err)
	}
	if !errors.Is(err, pgx.ErrTxClosed) || !strings.Contains(err.Error(), "savepoint cleanup") {
		t.Fatalf("expected unconfirmed savepoint cleanup wrapping pgx.ErrTxClosed, got %v", err)
	}
	if parentTx.rollbackCalls != 1 {
		t.Fatalf("expected parent rollback=1, got %d", parentTx.rollbackCalls)
	}
	if parentScope.unconfirmed() == nil {
		t.Fatal("expected parent scope to be marked unconfirmed")
	}
}
