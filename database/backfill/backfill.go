// Package backfill runs data migrations (M3): every data change, small or
// large, goes through one engine that works in short, resumable batches.
package backfill

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/omoleen/trellis/timeutil"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pressly/goose/v3"
)

// Spec describes one data migration. Exactly one of Statement or Batch is set.
type Spec struct {
	// Statement is run with $1 = BatchSize until it affects no rows. It must be
	// idempotent and touch at most $1 rows per run. It locks with plain
	// FOR UPDATE, never SKIP LOCKED: a run that changes nothing ends the
	// backfill, so a row skipped because a writer held it would stay unfilled.
	Statement string
	// Batch processes up to limit rows in tx and returns how many it changed;
	// 0 ends the backfill, so it must wait for locked rows, not skip them.
	Batch func(ctx context.Context, tx *sql.Tx, limit int) (int64, error)

	BatchSize        int           // default 1000
	Pause            time.Duration // between batches; default 50ms
	LockTimeout      time.Duration // default 2s
	StatementTimeout time.Duration // default 30s
}

var skipLocked = regexp.MustCompile(`(?i)\bSKIP\s+LOCKED\b`)

// clock measures the inline budget.
var clock timeutil.Clock = timeutil.System{}

// InlineBudget bounds how long cmd/migrate drives a backfill before leaving
// it to the backfill Job. Default 60s; set from config.
var InlineBudget = 60 * time.Second

var (
	mu       sync.Mutex
	registry = map[string]Spec{}
)

// Register declares the calling file (migrations/NNNNN_data_<name>.go) as a
// data migration: a goose migration at its version that records the backfill
// and drives it inline for up to InlineBudget. Data migrations are
// forward-only.
func Register(spec Spec) {
	_, file, _, ok := runtime.Caller(1)
	if !ok {
		panic("backfill.Register: cannot find the calling file")
	}
	register(file, spec)
}

func register(file string, spec Spec) {
	name := strings.TrimSuffix(filepath.Base(file), ".go")
	if (spec.Statement == "") == (spec.Batch == nil) {
		panic("backfill.Register " + name + ": set exactly one of Statement or Batch")
	}
	if skipLocked.MatchString(spec.Statement) {
		// A batch that changes no row marks the backfill done. Rows an app
		// writer holds would be skipped, not waited for, and stay unfilled
		// for good. Lock with plain FOR UPDATE: one lease holder runs a
		// backfill, and lock_timeout bounds the wait (the batch retries).
		panic("backfill.Register " + name + ": the statement must not use SKIP LOCKED: skipped rows would never be filled")
	}
	if spec.BatchSize <= 0 {
		spec.BatchSize = 1000
	}
	if spec.Pause <= 0 {
		spec.Pause = 50 * time.Millisecond
	}
	if spec.LockTimeout <= 0 {
		spec.LockTimeout = 2 * time.Second
	}
	if spec.StatementTimeout <= 0 {
		spec.StatementTimeout = 30 * time.Second
	}
	mu.Lock()
	if _, dup := registry[name]; dup {
		mu.Unlock()
		panic("backfill.Register: duplicate " + name)
	}
	registry[name] = spec
	mu.Unlock()
	goose.AddNamedMigrationNoTxContext(file, func(ctx context.Context, db *sql.DB) error {
		if _, err := db.ExecContext(ctx,
			`INSERT INTO platform.backfills (name) VALUES ($1) ON CONFLICT (name) DO NOTHING`, name); err != nil {
			return fmt.Errorf("record backfill %s: %w", name, err)
		}
		_, err := Drive(ctx, db, name, Holder(), InlineBudget)
		return err
	}, nil)
}

func lookup(name string) (Spec, bool) {
	mu.Lock()
	defer mu.Unlock()
	s, ok := registry[name]
	return s, ok
}

// Holder names this process in a lease: host and pid.
func Holder() string {
	host, _ := os.Hostname() // an empty host still leaves the pid, which is enough to tell runs apart in logs
	return fmt.Sprintf("%s:%d", host, os.Getpid())
}

// Drive runs batches of the named backfill until it is done, budget elapses
// (0 = no limit), or ctx ends. It takes the backfill's lease first; if another
// process holds it, Drive returns (false, nil) without doing anything.
func Drive(ctx context.Context, db *sql.DB, name, holder string, budget time.Duration) (done bool, err error) {
	spec, ok := lookup(name)
	if !ok {
		return false, fmt.Errorf("backfill %s: not registered in this binary", name)
	}
	lease := spec.StatementTimeout + time.Minute
	var status string
	err = db.QueryRowContext(ctx, `
		UPDATE platform.backfills
		SET locked_by = $2, locked_until = now() + make_interval(secs => $3)
		WHERE name = $1 AND status = 'pending'
		  AND (locked_until IS NULL OR locked_until < now() OR locked_by = $2)
		RETURNING status`, name, holder, lease.Seconds()).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		// Done already, held by another process, or never recorded.
		var current string
		if err := db.QueryRowContext(ctx, `SELECT status FROM platform.backfills WHERE name = $1`, name).Scan(&current); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return false, fmt.Errorf("backfill %s: not recorded; its migration has not run", name)
			}
			return false, err
		}
		return current == "done", nil
	}
	if err != nil {
		return false, fmt.Errorf("backfill %s: take lease: %w", name, err)
	}
	defer func() {
		if _, relErr := db.ExecContext(context.WithoutCancel(ctx), `
			UPDATE platform.backfills SET locked_by = NULL, locked_until = NULL
			WHERE name = $1 AND locked_by = $2`, name, holder); relErr != nil {
			err = errors.Join(err, fmt.Errorf("backfill %s: release lease: %w", name, relErr))
		}
	}()

	var deadline time.Time
	if budget > 0 {
		deadline = clock.Now().Add(budget)
	}
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if !deadline.IsZero() && clock.Now().After(deadline) {
			return false, nil // the backfill Job continues it
		}
		finished, held, err := batch(ctx, db, name, holder, spec, lease)
		switch {
		case err != nil && ctx.Err() != nil:
			return false, ctx.Err() // stopping (SIGTERM): the batch rolled back, nothing to record
		case lockTimeout(err):
			// The batch waited on a row the application holds: try again.
		case err != nil:
			if _, recErr := db.ExecContext(context.WithoutCancel(ctx),
				`UPDATE platform.backfills SET last_error = $2 WHERE name = $1`, name, err.Error()); recErr != nil {
				err = errors.Join(err, recErr)
			}
			return false, fmt.Errorf("backfill %s: %w", name, err)
		case !held:
			return false, nil // the lease expired and another process took over
		case finished:
			return true, nil
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(spec.Pause):
		}
	}
}

// batch runs one batch in its own transaction. It reports whether the
// backfill finished (the batch changed nothing) and whether this process
// still held the lease.
func batch(ctx context.Context, db *sql.DB, name, holder string, spec Spec, lease time.Duration) (finished, held bool, err error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, false, err
	}
	defer func() {
		if rbErr := tx.Rollback(); rbErr != nil && !errors.Is(rbErr, sql.ErrTxDone) {
			err = errors.Join(err, rbErr)
		}
	}()
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("SET LOCAL lock_timeout = %d; SET LOCAL statement_timeout = %d",
		spec.LockTimeout.Milliseconds(), spec.StatementTimeout.Milliseconds())); err != nil {
		return false, false, err
	}
	var n int64
	if spec.Statement != "" {
		res, err := tx.ExecContext(ctx, spec.Statement, spec.BatchSize)
		if err != nil {
			return false, false, err
		}
		if n, err = res.RowsAffected(); err != nil {
			return false, false, err
		}
	} else if n, err = spec.Batch(ctx, tx, spec.BatchSize); err != nil {
		return false, false, err
	}
	var res sql.Result
	if n == 0 {
		res, err = tx.ExecContext(ctx, `
			UPDATE platform.backfills
			SET status = 'done', finished_at = now(), last_error = NULL
			WHERE name = $1 AND locked_by = $2`, name, holder)
	} else {
		res, err = tx.ExecContext(ctx, `
			UPDATE platform.backfills
			SET rows_done = rows_done + $3, last_error = NULL,
			    locked_until = now() + make_interval(secs => $4)
			WHERE name = $1 AND locked_by = $2`, name, holder, n, lease.Seconds())
	}
	if err != nil {
		return false, false, err
	}
	if affected, err := res.RowsAffected(); err != nil || affected == 0 {
		return false, false, err // lease lost: roll back this batch
	}
	if err := tx.Commit(); err != nil {
		return false, false, err
	}
	return n == 0, true, nil
}

// NextPending returns the lowest-numbered backfill that is not done.
func NextPending(ctx context.Context, db *sql.DB) (name string, ok bool, err error) {
	err = db.QueryRowContext(ctx,
		`SELECT name FROM platform.backfills WHERE status = 'pending' ORDER BY name LIMIT 1`).Scan(&name)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	return name, err == nil, err
}

func lockTimeout(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "55P03"
}
