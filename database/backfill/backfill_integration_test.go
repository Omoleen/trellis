//go:build integration

package backfill_test

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omoleen/trellis/database/backfill"
)

func TestDriveRunsBatchesUntilNothingChanges(t *testing.T) {
	t.Parallel()
	db := setup(t, markItems)
	done, err := backfill.Drive(context.Background(), db, markItems, "me", 0)
	if err != nil || !done {
		t.Fatalf("Drive = %v, %v; want done", done, err)
	}
	r := state(t, db, markItems)
	if r.status != "done" || r.rowsDone != 25 || r.left != 0 || r.lockedBy.Valid {
		t.Fatalf("got %+v, want done, 25 rows, lease released", r)
	}
	// Driving a finished backfill again is a no-op that reports done.
	if done, err := backfill.Drive(context.Background(), db, markItems, "me", 0); err != nil || !done {
		t.Fatalf("second Drive = %v, %v", done, err)
	}
}

func TestDriveLeavesAHeldBackfillAlone(t *testing.T) {
	t.Parallel()
	db := setup(t, markItems)
	if _, err := db.Exec(`UPDATE platform.backfills SET locked_by = 'other', locked_until = now() + interval '1 hour' WHERE name = $1`, markItems); err != nil {
		t.Fatal(err)
	}
	done, err := backfill.Drive(context.Background(), db, markItems, "me", 0)
	if err != nil || done {
		t.Fatalf("Drive = %v, %v; want (false, nil)", done, err)
	}
	if r := state(t, db, markItems); r.left != 25 || r.lockedBy.String != "other" {
		t.Fatalf("got %+v, want untouched and still held by other", r)
	}
}

func TestDriveTakesOverAnExpiredLease(t *testing.T) {
	t.Parallel()
	db := setup(t, markItems)
	if _, err := db.Exec(`UPDATE platform.backfills SET locked_by = 'crashed', locked_until = now() - interval '1 second' WHERE name = $1`, markItems); err != nil {
		t.Fatal(err)
	}
	if done, err := backfill.Drive(context.Background(), db, markItems, "me", 0); err != nil || !done {
		t.Fatalf("Drive = %v, %v; want done", done, err)
	}
}

func TestDriveStopsAtTheBudgetAndResumes(t *testing.T) {
	t.Parallel()
	db := setup(t, markItems)
	if done, err := backfill.Drive(context.Background(), db, markItems, "me", time.Nanosecond); err != nil || done {
		t.Fatalf("Drive = %v, %v; want stopped by the budget", done, err)
	}
	if r := state(t, db, markItems); r.status != "pending" || r.lockedBy.Valid {
		t.Fatalf("got %+v, want pending with the lease released", r)
	}
	if done, err := backfill.Drive(context.Background(), db, markItems, "next run", 0); err != nil || !done {
		t.Fatalf("resume = %v, %v", done, err)
	}
	if r := state(t, db, markItems); r.rowsDone != 25 || r.left != 0 {
		t.Fatalf("got %+v, want every row done exactly once", r)
	}
}

func TestDriveUnknownOrUnrecorded(t *testing.T) {
	t.Parallel()
	db := setup(t)
	if _, err := backfill.Drive(context.Background(), db, "99999_data_not_in_binary", "me", 0); err == nil ||
		!strings.Contains(err.Error(), "not registered") {
		t.Fatalf("unknown backfill: %v", err)
	}
	if _, err := backfill.Drive(context.Background(), db, markItems, "me", 0); err == nil ||
		!strings.Contains(err.Error(), "not recorded") {
		t.Fatalf("unrecorded backfill: %v", err)
	}
}

func TestNextPendingIsTheLowestNumbered(t *testing.T) {
	t.Parallel()
	db := setup(t, "00009_data_b", "00003_data_a")
	ctx := context.Background()
	if name, ok, err := backfill.NextPending(ctx, db); err != nil || !ok || name != "00003_data_a" {
		t.Fatalf("NextPending = %q, %v, %v", name, ok, err)
	}
	if _, err := db.Exec(`UPDATE platform.backfills SET status = 'done'`); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := backfill.NextPending(ctx, db); err != nil || ok {
		t.Fatalf("nothing pending: ok=%v err=%v", ok, err)
	}
}

// The scripted backfill's tests share its batch function, so they run in sequence.

func TestScriptedBackfill(t *testing.T) {
	t.Run("an error is recorded and the next run continues", func(t *testing.T) {
		db := setup(t, scripted)
		var calls atomic.Int32
		boom := errors.New("third-party lookup failed")
		fn := func(ctx context.Context, tx *sql.Tx, limit int) (int64, error) {
			switch calls.Add(1) {
			case 1:
				return mark(ctx, tx, limit)
			case 2:
				return 0, boom
			default:
				return mark(ctx, tx, limit)
			}
		}
		scriptedBatch.Store(&fn)
		if _, err := backfill.Drive(context.Background(), db, scripted, "me", 0); !errors.Is(err, boom) {
			t.Fatalf("got %v, want the batch error", err)
		}
		r := state(t, db, scripted)
		if r.status != "pending" || r.rowsDone != 10 || r.lastErr.String != boom.Error() || r.lockedBy.Valid {
			t.Fatalf("after the error: %+v, want first batch kept, error recorded, lease released", r)
		}
		if done, err := backfill.Drive(context.Background(), db, scripted, "me", 0); err != nil || !done {
			t.Fatalf("rerun = %v, %v", done, err)
		}
		if r := state(t, db, scripted); r.rowsDone != 25 || r.left != 0 || r.lastErr.Valid {
			t.Fatalf("after the rerun: %+v, want finished with the error cleared", r)
		}
	})

	t.Run("a lock timeout retries the batch", func(t *testing.T) {
		db := setup(t, scripted)
		fn := func(ctx context.Context, tx *sql.Tx, limit int) (int64, error) {
			// Deliberately no SKIP LOCKED: this batch waits on locked rows.
			res, err := tx.ExecContext(ctx, `UPDATE public.items SET done = true
				WHERE id IN (SELECT id FROM public.items WHERE NOT done ORDER BY id LIMIT $1 FOR UPDATE)`, limit)
			if err != nil {
				return 0, err
			}
			return res.RowsAffected()
		}
		scriptedBatch.Store(&fn)
		holder, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := holder.Exec(`SELECT id FROM public.items WHERE id = 1 FOR UPDATE`); err != nil {
			t.Fatal(err)
		}
		release := time.AfterFunc(400*time.Millisecond, func() { _ = holder.Rollback() })
		defer release.Stop()
		start := time.Now()
		if done, err := backfill.Drive(context.Background(), db, scripted, "me", 0); err != nil || !done {
			t.Fatalf("Drive = %v, %v; want done once the lock was released", done, err)
		}
		if time.Since(start) < 400*time.Millisecond {
			t.Fatal("finished before the row lock was released")
		}
		if r := state(t, db, scripted); r.rowsDone != 25 || r.left != 0 || r.lastErr.Valid {
			t.Fatalf("got %+v, want all rows and no recorded error", r)
		}
	})

	t.Run("cancellation stops between batches and keeps progress", func(t *testing.T) {
		db := setup(t, scripted)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		fn := func(ctx context.Context, tx *sql.Tx, limit int) (int64, error) {
			n, err := mark(ctx, tx, limit)
			cancel() // SIGTERM arrives during the first batch
			return n, err
		}
		scriptedBatch.Store(&fn)
		if _, err := backfill.Drive(ctx, db, scripted, "me", 0); !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want context.Canceled", err)
		}
		r := state(t, db, scripted)
		if r.status != "pending" || r.lockedBy.Valid {
			t.Fatalf("got %+v, want pending with the lease released", r)
		}
		if r.rowsDone+int64(r.left) != 25 {
			t.Fatalf("rows_done %d and %d left do not add up to 25: progress lost or doubled", r.rowsDone, r.left)
		}
	})

	t.Run("a lost lease rolls back the batch", func(t *testing.T) {
		db := setup(t, scripted)
		fn := func(ctx context.Context, tx *sql.Tx, limit int) (int64, error) {
			// Another process took the lease after ours expired.
			if _, err := db.ExecContext(ctx, `UPDATE platform.backfills SET locked_by = 'other' WHERE name = $1`, scripted); err != nil {
				return 0, err
			}
			return mark(ctx, tx, limit)
		}
		scriptedBatch.Store(&fn)
		if done, err := backfill.Drive(context.Background(), db, scripted, "me", 0); err != nil || done {
			t.Fatalf("Drive = %v, %v; want (false, nil)", done, err)
		}
		if r := state(t, db, scripted); r.left != 25 || r.rowsDone != 0 || r.lockedBy.String != "other" {
			t.Fatalf("got %+v, want the batch rolled back and the new holder kept", r)
		}
	})
}

func mark(ctx context.Context, tx *sql.Tx, limit int) (int64, error) {
	res, err := tx.ExecContext(ctx, `UPDATE public.items SET done = true
		WHERE id IN (SELECT id FROM public.items WHERE NOT done LIMIT $1 FOR UPDATE SKIP LOCKED)`, limit)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
