//go:build integration

package migrate_test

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

// The template is an empty database with the app role: each test runs the
// migrations itself.
func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	pg, err = testkit.StartPostgres(ctx, testkit.PostgresOptions{
		Image: "postgres:17", TemplateKey: "migrate-tests-v1",
		Migrate: func(ctx context.Context, ownerURL string) error {
			db, err := sql.Open("pgx", ownerURL)
			if err != nil {
				return err
			}
			defer db.Close()
			_, err = db.ExecContext(ctx, `DO $$ BEGIN
				IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'app_rw') THEN CREATE ROLE app_rw LOGIN NOINHERIT; END IF;
			END $$`)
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

func ownerDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", pg.DB(t).OwnerURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}
