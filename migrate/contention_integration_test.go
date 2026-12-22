//go:build integration

package migrate_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/omoleen/trellis/migrate"
	"github.com/omoleen/trellis/testkit"
)

// §11.7a, lock contention: an app writer holds some of the rows a backfill
// must change. The backfill must not take "no row changed" for "done":
// it waits for the writer (or retries after lock_timeout) and finishes only
// when every row is filled.
func TestABackfillDoesNotFinishPastRowsAWriterHolds(t *testing.T) {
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
	release := testkit.HoldLocks(t, d.OwnerURL, `SELECT id FROM public.notes WHERE id > 89 FOR UPDATE`)
	done := make(chan error, 1)
	go func() { done <- migrate.Backfill(ctx, db) }()
	select {
	case err := <-done:
		t.Fatalf("the backfill finished (%v) while a writer held 6 of its rows: %+v", err, read(t, db))
	case <-time.After(2 * time.Second):
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if s := read(t, db); s.status != "done" || s.missing != 0 {
		t.Fatalf("after the writer committed: %+v, want done with every row filled", s)
	}
}
