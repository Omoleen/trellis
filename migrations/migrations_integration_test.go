//go:build integration

package migrations_test

import (
	"context"
	"database/sql"
	"log"
	"os"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/omoleen/trellis/migrate"
	"github.com/omoleen/trellis/migrations"
	"github.com/omoleen/trellis/testkit"
)

var pg *testkit.Postgres

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	pg, err = testkit.StartPostgres(ctx, testkit.PostgresOptions{
		Image: "postgres:17", TemplateKey: "core-migrations-empty-v1",
		Migrate: func(ctx context.Context, ownerURL string) error {
			// The template holds only the app role; each test runs the migrations.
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

func TestCoreMigrationsApplyAndRollBack(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("pgx", pg.DB(t).OwnerURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	if err := migrate.Up(ctx, db, migrations.FS); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"platform.events", "platform.event_cursors", "platform.tenants",
		"platform.idempotency", "platform.backfills", "platform.instances", "river.river_job"} {
		var ok bool
		if err := db.QueryRow(`SELECT to_regclass($1) IS NOT NULL`, table).Scan(&ok); err != nil || !ok {
			t.Errorf("%s missing (%v)", table, err)
		}
	}
	var riverVersion int
	if err := db.QueryRow(`SELECT max(version) FROM river.river_migration`).Scan(&riverVersion); err != nil || riverVersion < 6 {
		t.Errorf("River's own migration record = %d (%v)", riverVersion, err)
	}
	// app_rw has no table privileges of its own on platform tables (NOINHERIT):
	// only through SET ROLE.
	var direct bool
	if err := db.QueryRow(`SELECT has_table_privilege('app_rw', 'platform.events', 'INSERT')`).Scan(&direct); err != nil || direct {
		t.Errorf("app_rw can insert events without SET ROLE (%v)", err)
	}
	// Down all the way, then up again: every file's Down works and the
	// sequence can be reapplied.
	p, err := goose.NewProvider(goose.DialectPostgres, db, migrations.FS)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.DownTo(ctx, 0); err != nil {
		t.Fatalf("down: %v", err)
	}
	var gone bool
	if err := db.QueryRow(`SELECT to_regnamespace('platform') IS NULL AND to_regnamespace('river') IS NULL`).Scan(&gone); err != nil || !gone {
		t.Fatalf("schemas left after down (%v)", err)
	}
	if err := migrate.Up(ctx, db, migrations.FS); err != nil {
		t.Fatalf("up again: %v", err)
	}
	var client bool
	if err := db.QueryRow(`SELECT has_table_privilege('platform_client', 'platform.events', 'INSERT')
		AND NOT has_table_privilege('platform_client', 'platform.events', 'SELECT')`).Scan(&client); err != nil || !client {
		t.Errorf("platform_client must insert events but not read them (%v)", err)
	}
}
