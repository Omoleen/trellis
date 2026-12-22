//go:build integration

package migrate_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/omoleen/trellis/migrate"
	"github.com/omoleen/trellis/testkit"
)

// The child: `migrate backfill`, stopped by SIGTERM as cmd/migrate is.
func TestBackfillChild(t *testing.T) {
	if !testkit.IsTestProcess() {
		t.Skip("run by TestAnInterruptedBackfillResumesToTheSameResult")
	}
	db, err := sql.Open("pgx", os.Getenv("CHILD_DB"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	fmt.Println("STARTED")
	fmt.Printf("EXIT %v\n", migrate.Backfill(ctx, db))
	_ = db.Close()
}

// §11.7a, backfill interrupted: SIGTERM reaches `migrate backfill` while a
// batch is in progress; a second run resumes. The batch in flight rolls
// back, nothing is counted twice, and the result equals an uninterrupted
// run: every row filled, rows_done = 95.
func TestAnInterruptedBackfillResumesToTheSameResult(t *testing.T) {
	budget(t, time.Nanosecond) // left to the backfill Job
	d := pg.DB(t)
	db, err := sql.Open("pgx", d.OwnerURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	if err := migrate.Up(ctx, db, expandOnly()); err != nil {
		t.Fatal(err)
	}
	// A writer holds the last rows, so the backfill is mid-batch when the
	// signal comes.
	release := testkit.HoldLocks(t, d.OwnerURL, `SELECT id FROM public.notes WHERE id > 85 FOR UPDATE`)
	child := testkit.StartTestProcess(t, "TestBackfillChild", "CHILD_DB="+d.OwnerURL)
	child.WaitFor(t, "STARTED", 30*time.Second)
	owner, err := pgx.Connect(ctx, d.OwnerURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Close(context.Background()) })
	testkit.Eventually(t, 30*time.Second, func() (bool, error) {
		var n int
		err := owner.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND query ILIKE '%public.notes%'`).Scan(&n)
		return n == 1, err
	})
	if err := child.Terminate(t, 30*time.Second); err != nil {
		t.Fatalf("migrate backfill exited with %v after SIGTERM, want a clean stop", err)
	}
	mid := read(t, db)
	if mid.status == "done" || mid.missing == 0 || mid.rowsDone != int64(95-mid.missing) {
		t.Fatalf("after SIGTERM: %+v, want unfinished, with rows_done matching the rows filled", mid)
	}
	release()

	again := testkit.StartTestProcess(t, "TestBackfillChild", "CHILD_DB="+d.OwnerURL)
	again.WaitFor(t, "EXIT <nil>", 60*time.Second)
	if s := read(t, db); s.status != "done" || s.missing != 0 || s.rowsDone != 95 {
		t.Fatalf("after resuming: %+v, want what an uninterrupted run leaves: done, every row, rows_done 95", s)
	}
}
