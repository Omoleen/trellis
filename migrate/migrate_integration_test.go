//go:build integration

package migrate_test

import (
	"context"
	"database/sql"
	"io/fs"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/omoleen/trellis/database/backfill"
	"github.com/omoleen/trellis/migrate"
)

const backfillName = "00003_data_fill_upper_test"

// testdata/full holds the fixture migrations: platform table, a notes
// table with 95 rows (expand), and the contract that needs the backfill
// registered in 00003_data_fill_upper_test.go.
func full() fs.FS { return os.DirFS("testdata/full") }

// expandOnly is the release before the contract ships.
func expandOnly() fs.FS {
	return withoutFile{full(), "00004_schema_upper_not_null.sql"}
}

// withoutFile hides one file of an fs.FS.
type withoutFile struct {
	fs.FS
	name string
}

func (w withoutFile) Open(name string) (fs.File, error) {
	if name == w.name {
		return nil, fs.ErrNotExist
	}
	return w.FS.Open(name)
}

func (w withoutFile) ReadDir(name string) ([]fs.DirEntry, error) {
	entries, err := fs.ReadDir(w.FS, name)
	out := entries[:0]
	for _, e := range entries {
		if e.Name() != w.name {
			out = append(out, e)
		}
	}
	return out, err
}

// budget sets backfill.InlineBudget for one test. Tests that change it do not
// run in parallel.
func budget(t *testing.T, d time.Duration) {
	old := backfill.InlineBudget
	backfill.InlineBudget = d
	t.Cleanup(func() { backfill.InlineBudget = old })
}

type state struct {
	status   string
	rowsDone int64
	missing  int
	notNull  bool
	version  int64
}

func read(t *testing.T, db *sql.DB) state {
	t.Helper()
	ctx := context.Background()
	var s state
	if err := db.QueryRowContext(ctx, `SELECT status, rows_done FROM platform.backfills WHERE name = $1`, backfillName).
		Scan(&s.status, &s.rowsDone); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM public.notes WHERE upper IS DISTINCT FROM upper(body)`).Scan(&s.missing); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT attnotnull FROM pg_attribute WHERE attrelid = 'public.notes'::regclass AND attname = 'upper'`).Scan(&s.notNull); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT max(version_id) FROM goose_db_version`).Scan(&s.version); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestSmallBackfillFinishesInline(t *testing.T) {
	budget(t, time.Minute)
	db := ownerDB(t)
	if err := migrate.Up(context.Background(), db, full()); err != nil {
		t.Fatal(err)
	}
	s := read(t, db)
	if s.status != "done" || s.rowsDone != 95 || s.missing != 0 || !s.notNull || s.version != 4 {
		t.Fatalf("got %+v, want done, 95 rows, contract applied at version 4", s)
	}
	// Running again changes nothing.
	if err := migrate.Up(context.Background(), db, full()); err != nil {
		t.Fatal(err)
	}
	if again := read(t, db); again != s {
		t.Fatalf("second run changed state: %+v -> %+v", s, again)
	}
}

func TestLargeBackfillIsLeftToTheBackfillJob(t *testing.T) {
	budget(t, time.Nanosecond) // the budget runs out before the first batch
	db := ownerDB(t)
	ctx := context.Background()
	if err := migrate.Up(ctx, db, expandOnly()); err != nil {
		t.Fatal(err)
	}
	if s := read(t, db); s.status != "pending" || s.missing != 95 || s.version != 3 {
		t.Fatalf("after migrate: %+v, want pending, untouched, version 3 (the deploy went on)", s)
	}
	if err := migrate.Backfill(ctx, db); err != nil {
		t.Fatal(err)
	}
	if s := read(t, db); s.status != "done" || s.missing != 0 {
		t.Fatalf("after the backfill Job: %+v, want done", s)
	}
	if err := migrate.Up(ctx, db, full()); err != nil {
		t.Fatal(err)
	}
	if s := read(t, db); !s.notNull || s.version != 4 {
		t.Fatalf("contract not applied in the next release: %+v", s)
	}
}

func TestContractWaitsForTheBackfillItRequires(t *testing.T) {
	budget(t, time.Nanosecond)
	db := ownerDB(t)
	// Expand, backfill and contract in one run: migrate must finish the
	// backfill before SET NOT NULL, or the ALTER would fail on NULL rows.
	if err := migrate.Up(context.Background(), db, full()); err != nil {
		t.Fatal(err)
	}
	if s := read(t, db); s.status != "done" || s.missing != 0 || !s.notNull {
		t.Fatalf("got %+v, want the backfill completed before the contract", s)
	}
}

func TestConcurrentMigrateRunsApplyEachMigrationOnce(t *testing.T) {
	budget(t, time.Minute)
	db := ownerDB(t)
	var wg sync.WaitGroup
	errs := make(chan error, 3)
	for range 3 {
		wg.Go(func() { errs <- migrate.Up(context.Background(), db, full()) })
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	s := read(t, db)
	if s.rowsDone != 95 || s.missing != 0 || s.version != 4 {
		t.Fatalf("got %+v, want each row filled once and version 4", s)
	}
	var applied int
	if err := db.QueryRow(`SELECT count(*) FROM goose_db_version WHERE version_id > 0`).Scan(&applied); err != nil {
		t.Fatal(err)
	}
	if applied != 4 {
		t.Fatalf("%d migrations recorded, want 4", applied)
	}
}

func TestBackfillJobWithNothingPendingExits(t *testing.T) {
	budget(t, time.Minute)
	db := ownerDB(t)
	ctx := context.Background()
	if err := migrate.Up(ctx, db, full()); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- migrate.Backfill(ctx, db) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("backfill Job did not exit with nothing pending")
	}
}

func TestBrokenSchemaFileStopsTheRun(t *testing.T) {
	budget(t, time.Minute)
	db := ownerDB(t)
	broken := fstest.MapFS{"00004_schema_broken.sql": {Data: []byte("-- +goose Up\nALTER TABLE public.missing ADD COLUMN x int;\n")}}
	for _, name := range []string{"00001_schema_platform.sql", "00002_schema_notes.sql"} {
		data, err := fs.ReadFile(full(), name)
		if err != nil {
			t.Fatal(err)
		}
		broken[name] = &fstest.MapFile{Data: data}
	}
	err := migrate.Up(context.Background(), db, broken)
	if err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("got %v, want the failing statement's error", err)
	}
	if s := read(t, db); s.version != 3 {
		t.Fatalf("version %d, want 3 (the failed file is not recorded)", s.version)
	}
}
