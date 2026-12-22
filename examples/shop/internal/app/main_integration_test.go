//go:build integration

package app_test

import (
	"context"
	"database/sql"
	"log"
	"os"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/omoleen/trellis/migrate"
	"github.com/omoleen/trellis/testkit"

	"github.com/omoleen/trellis/examples/shop/migrations"
)

var pg *testkit.Postgres

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	pg, err = testkit.StartPostgres(ctx, testkit.PostgresOptions{Image: "postgres:17", TemplateKey: "shop-v1",
		Migrate: func(ctx context.Context, ownerURL string) error {
			db, err := sql.Open("pgx", ownerURL)
			if err != nil {
				return err
			}
			defer func() { _ = db.Close() }()
			return migrate.Up(ctx, db, migrations.FS)
		}})
	if err != nil {
		log.Fatal(err)
	}
	code := m.Run()
	_ = pg.Terminate(ctx)
	os.Exit(code)
}
