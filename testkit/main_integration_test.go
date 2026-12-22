//go:build integration

package testkit_test

import (
	"context"
	"log"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/omoleen/trellis/testkit"
)

const fixture = `
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'app_rw') THEN
        CREATE ROLE app_rw LOGIN NOINHERIT;
    END IF;
END $$;
CREATE TABLE public.notes (body TEXT NOT NULL);
GRANT SELECT, INSERT ON public.notes TO app_rw;`

func migrateFixture(ctx context.Context, ownerURL string) error {
	conn, err := pgx.Connect(ctx, ownerURL)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	_, err = conn.Exec(ctx, fixture)
	return err
}

var pg *testkit.Postgres

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	pg, err = testkit.StartPostgres(ctx, testkit.PostgresOptions{
		Image: "postgres:17", TemplateKey: "testkit-tests-v1", Migrate: migrateFixture,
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
