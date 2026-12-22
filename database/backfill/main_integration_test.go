//go:build integration

package backfill_test

import (
	"context"
	"database/sql"
	"log"
	"os"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/omoleen/trellis/testkit"
)

var pg *testkit.Postgres

const schema = `
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'app_rw') THEN CREATE ROLE app_rw LOGIN NOINHERIT; END IF;
END $$;
CREATE SCHEMA platform;
CREATE TABLE platform.backfills (
    name         TEXT        PRIMARY KEY,
    status       TEXT        NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'done')),
    rows_done    BIGINT      NOT NULL DEFAULT 0,
    locked_by    TEXT        NULL,
    locked_until TIMESTAMPTZ NULL,
    last_error   TEXT        NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at  TIMESTAMPTZ NULL
);
CREATE TABLE public.items (id SERIAL PRIMARY KEY, done BOOLEAN NOT NULL DEFAULT false);
INSERT INTO public.items (done) SELECT false FROM generate_series(1, 25);`

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	pg, err = testkit.StartPostgres(ctx, testkit.PostgresOptions{
		Image: "postgres:17", TemplateKey: "backfill-tests-v1",
		Migrate: func(ctx context.Context, ownerURL string) error {
			db, err := sql.Open("pgx", ownerURL)
			if err != nil {
				return err
			}
			defer db.Close()
			_, err = db.ExecContext(ctx, schema)
			return err
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	code := m.Run()
	if err := pg.Terminate(ctx); err != nil {
		log.Print(err)
	}
	os.Exit(code)
}

// setup gives a test its own database with the named backfill recorded as
// pending, as its migration would have left it.
func setup(t *testing.T, names ...string) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", pg.DB(t).OwnerURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, n := range names {
		if _, err := db.Exec(`INSERT INTO platform.backfills (name) VALUES ($1)`, n); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

type row struct {
	status   string
	rowsDone int64
	lastErr  sql.NullString
	lockedBy sql.NullString
	left     int
}

func state(t *testing.T, db *sql.DB, name string) row {
	t.Helper()
	var r row
	if err := db.QueryRow(`SELECT status, rows_done, last_error, locked_by FROM platform.backfills WHERE name = $1`, name).
		Scan(&r.status, &r.rowsDone, &r.lastErr, &r.lockedBy); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM public.items WHERE NOT done`).Scan(&r.left); err != nil {
		t.Fatal(err)
	}
	return r
}
