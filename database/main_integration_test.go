//go:build integration

package database_test

import (
	"context"
	_ "embed"
	"log"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/omoleen/trellis/testkit"
)

//go:embed testdata/schema.sql
var schema string

var pg *testkit.Postgres

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	pg, err = testkit.StartPostgres(ctx, testkit.PostgresOptions{
		Image:       "postgres:17",
		TemplateKey: "database-tests-v2",
		Migrate: func(ctx context.Context, ownerURL string) error {
			conn, err := pgx.Connect(ctx, ownerURL)
			if err != nil {
				return err
			}
			defer conn.Close(ctx)
			_, err = conn.Exec(ctx, schema)
			return err
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	code := m.Run()
	if sharedPair != nil {
		if err := sharedPair.Terminate(ctx); err != nil {
			log.Print(err)
		}
	}
	if err := pg.Terminate(ctx); err != nil {
		log.Print(err)
	}
	os.Exit(code)
}
