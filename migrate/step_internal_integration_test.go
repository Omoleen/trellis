//go:build integration

package migrate

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/pressly/goose/v3"

	"github.com/omoleen/trellis/database/backfill"
	"github.com/omoleen/trellis/testkit"
)

// White-box (T15): the race between two migrate runs cannot be produced on
// demand through Up, so step is called with the stale view such a run has.

var (
	internalOnce sync.Once
	internalPG   *testkit.Postgres
	internalErr  error
)

// ownerDB reuses the template the package's TestMain built.
func ownerDB(t *testing.T) *sql.DB {
	t.Helper()
	internalOnce.Do(func() {
		internalPG, internalErr = testkit.StartPostgres(context.Background(), testkit.PostgresOptions{
			Image: "postgres:17", TemplateKey: "migrate-tests-v1",
			Migrate: func(context.Context, string) error { return errors.New("TestMain builds this template") },
		})
	})
	if internalErr != nil {
		t.Fatal(internalErr)
	}
	db, err := sql.Open("pgx", internalPG.DB(t).OwnerURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestStepWithAStaleViewDoesNotSkipABackfillCheck(t *testing.T) {
	old := backfill.InlineBudget
	backfill.InlineBudget = time.Nanosecond // leave the backfill pending
	t.Cleanup(func() { backfill.InlineBudget = old })
	ctx := context.Background()
	db := ownerDB(t)
	fsys := os.DirFS("testdata/full")

	p, err := newProvider(db, fsys)
	if err != nil {
		t.Fatal(err)
	}
	// This run read "next = 00003" ...
	var stale *goose.Source
	for _, s := range p.ListSources() {
		if s.Version == 3 {
			stale = s
		}
	}
	// ... and another run applied up to 00003 meanwhile, its backfill still pending.
	if _, err := p.UpTo(ctx, 3); err != nil {
		t.Fatal(err)
	}

	if err := step(ctx, p, db, fsys, stale); err != nil {
		t.Fatalf("step: %v (UpByOne would have applied 00004 over NULL rows)", err)
	}
	current, _, err := p.GetVersions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if current != 3 {
		t.Fatalf("version %d after a stale step, want 3: the contract ran without its backfill check", current)
	}
}
