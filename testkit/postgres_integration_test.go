//go:build integration

package testkit_test

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/omoleen/trellis/testkit"
)

func connect(t *testing.T, raw string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(context.Background(), raw)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func serverURL(t *testing.T, ownerURL string) (string, string) {
	t.Helper()
	u, err := url.Parse(ownerURL)
	if err != nil {
		t.Fatal(err)
	}
	db := strings.TrimPrefix(u.Path, "/")
	u.Path = "/postgres"
	return u.String(), db
}

func databaseExists(t *testing.T, server, name string) bool {
	t.Helper()
	var exists bool
	if err := connect(t, server).QueryRow(context.Background(),
		`SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)`, name).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	return exists
}

func TestEachTestGetsItsOwnMigratedDatabase(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	a, b := pg.DB(t), pg.DB(t)
	if _, err := connect(t, a.AppURL).Exec(ctx, `INSERT INTO public.notes VALUES ('only in a')`); err != nil {
		t.Fatal(err) // also proves AppURL logs in as app_rw with the template's grants
	}
	var n int
	if err := connect(t, b.AppURL).QueryRow(ctx, `SELECT count(*) FROM public.notes`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("database b sees %d rows written to database a", n)
	}
	var user string
	if err := connect(t, a.AppURL).QueryRow(ctx, `SELECT current_user`).Scan(&user); err != nil || user != "app_rw" {
		t.Fatalf("AppURL connects as %q (%v), want app_rw", user, err)
	}
	if err := connect(t, a.OwnerURL).QueryRow(ctx, `SELECT current_user`).Scan(&user); err != nil || user != "app_owner" {
		t.Fatalf("OwnerURL connects as %q (%v), want app_owner", user, err)
	}
}

func TestDatabaseIsDroppedAfterTheTest(t *testing.T) {
	t.Parallel()
	var server, name string
	t.Run("uses a database", func(t *testing.T) {
		server, name = serverURL(t, pg.DB(t).OwnerURL)
		if !databaseExists(t, server, name) {
			t.Fatal("database missing during the test")
		}
	})
	if databaseExists(t, server, name) {
		t.Fatalf("database %s still exists after its test ended", name)
	}
}

// The remaining tests start a second StartPostgres against the same server,
// as another test package would. They set TEST_POSTGRES_URL, so they cannot
// run in parallel.

func TestTemplateIsBuiltOncePerKey(t *testing.T) {
	server, _ := serverURL(t, pg.DB(t).OwnerURL)
	t.Setenv("TEST_POSTGRES_URL", server)
	ctx := context.Background()
	key := "build-once-" + uuid.NewString()
	t.Cleanup(func() { dropTemplate(t, server, key) })

	var migrations atomic.Int32
	migrate := func(ctx context.Context, owner string) error {
		migrations.Add(1)
		return migrateFixture(ctx, owner)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for range 4 { // four test packages starting at once
		wg.Go(func() {
			_, err := testkit.StartPostgres(ctx, testkit.PostgresOptions{TemplateKey: key, Migrate: migrate})
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := migrations.Load(); got != 1 {
		t.Fatalf("template migrated %d times, want once", got)
	}
}

func TestFailedMigrationLeavesNoTemplate(t *testing.T) {
	server, _ := serverURL(t, pg.DB(t).OwnerURL)
	t.Setenv("TEST_POSTGRES_URL", server)
	ctx := context.Background()
	key := "broken-" + uuid.NewString()
	t.Cleanup(func() { dropTemplate(t, server, key) })

	boom := errors.New("migration 00007 failed")
	_, err := testkit.StartPostgres(ctx, testkit.PostgresOptions{TemplateKey: key,
		Migrate: func(context.Context, string) error { return boom }})
	if !errors.Is(err, boom) {
		t.Fatalf("got %v, want the migration error", err)
	}
	// A later run must rebuild rather than reuse a half-migrated template.
	p, err := testkit.StartPostgres(ctx, testkit.PostgresOptions{TemplateKey: key, Migrate: migrateFixture})
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if err := connect(t, p.DB(t).AppURL).QueryRow(ctx, `SELECT count(*) FROM public.notes`).Scan(&n); err != nil {
		t.Fatalf("rebuilt template is not migrated: %v", err)
	}
}

func dropTemplate(t *testing.T, server, key string) {
	t.Helper()
	conn := connect(t, server)
	for _, name := range []string{"tmpl_" + sanitizeKey(key), "tmpl_" + sanitizeKey(key) + "_building"} {
		if _, err := conn.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)"); err != nil {
			t.Logf("drop %s: %v", name, err)
		}
	}
}

// sanitizeKey mirrors testkit's database-name rule: lowercase alphanumerics,
// everything else '_', at most 40 characters.
func sanitizeKey(key string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(key) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
		if b.Len() >= 40 {
			break
		}
	}
	return b.String()
}

func TestLongTemplateKeysStillBuildAndReuse(t *testing.T) {
	// Postgres cuts identifiers at 63 bytes. Without testkit's own limit, a
	// long key would cut "<template>_building" down to the template's name.
	server, _ := serverURL(t, pg.DB(t).OwnerURL)
	t.Setenv("TEST_POSTGRES_URL", server)
	ctx := context.Background()
	key := "a-very-long-template-key-derived-from-a-hash-of-many-migration-files-" + uuid.NewString()
	t.Cleanup(func() { dropTemplate(t, server, key) })
	var migrations atomic.Int32
	migrate := func(ctx context.Context, owner string) error { migrations.Add(1); return migrateFixture(ctx, owner) }
	for range 2 {
		p, err := testkit.StartPostgres(ctx, testkit.PostgresOptions{TemplateKey: key, Migrate: migrate})
		if err != nil {
			t.Fatal(err)
		}
		var n int
		if err := connect(t, p.DB(t).AppURL).QueryRow(ctx, `SELECT count(*) FROM public.notes`).Scan(&n); err != nil {
			t.Fatalf("clone of a long-keyed template: %v", err)
		}
	}
	if got := migrations.Load(); got != 1 {
		t.Fatalf("long-keyed template migrated %d times, want once", got)
	}
}
