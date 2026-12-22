//go:build integration

package app_test

import (
	"context"
	"database/sql"
	"log"
	"os"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/omoleen/trellis/jobs/jobstest"
	"github.com/omoleen/trellis/migrate"
	"github.com/omoleen/trellis/migrations"
	"github.com/omoleen/trellis/testkit"
)

var pg *testkit.Postgres

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	pg, err = testkit.StartPostgres(ctx, testkit.PostgresOptions{
		Image: "postgres:17", TemplateKey: "app-v1",
		Migrate: func(ctx context.Context, ownerURL string) error {
			db, err := sql.Open("pgx", ownerURL)
			if err != nil {
				return err
			}
			defer db.Close()
			if err := migrate.Up(ctx, db, migrations.FS); err != nil {
				return err
			}
			_, err = db.ExecContext(ctx, jobstest.Fixture)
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
