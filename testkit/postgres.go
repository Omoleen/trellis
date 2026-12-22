package testkit

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
)

// Postgres gives every test its own database, cloned from a template that is
// migrated once per migration set. All test packages share one server:
// TEST_POSTGRES_URL (a CI service container or the compose database), or, when
// unset, a container this package starts for itself.
type Postgres struct {
	container *tcpostgres.PostgresContainer // nil when TEST_POSTGRES_URL is used
	baseURL   *url.URL                      // app_owner on the server
	template  string
}

// dbSeq numbers test databases across every Postgres in the process, so two
// instances never pick the same name.
var dbSeq atomic.Int64

type PostgresOptions struct {
	Image       string // container fallback only, e.g. "postgres:17"
	TemplateKey string // changes when migrations change, e.g. a hash of the migrations folder
	Migrate     func(ctx context.Context, ownerURL string) error
}

// StartPostgres prepares the shared template. Call it from TestMain.
func StartPostgres(ctx context.Context, opts PostgresOptions) (*Postgres, error) {
	p := &Postgres{template: "tmpl_" + sanitize(opts.TemplateKey)}
	raw := os.Getenv("TEST_POSTGRES_URL")
	if raw == "" {
		c, err := tcpostgres.Run(ctx, opts.Image,
			tcpostgres.WithUsername("app_owner"),
			tcpostgres.WithPassword("test"),
			tcpostgres.WithDatabase("postgres"),
			tcpostgres.BasicWaitStrategies(),
		)
		if err != nil {
			return nil, fmt.Errorf("start postgres: %w", err)
		}
		p.container = c
		if raw, err = c.ConnectionString(ctx, "sslmode=disable"); err != nil {
			return nil, err
		}
	}
	base, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}
	p.baseURL = base
	if err := p.ensureTemplate(ctx, opts.Migrate); err != nil {
		return nil, err
	}
	return p, nil
}

// ensureTemplate creates and migrates the template once. Test packages run in
// parallel, so creation is serialised with an advisory lock.
func (p *Postgres) ensureTemplate(ctx context.Context, migrate func(context.Context, string) error) error {
	conn, err := pgx.Connect(ctx, p.url("postgres"))
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }() // the lock (if any) goes with the connection
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock(hashtext($1))", p.template); err != nil {
		return err
	}
	// The lock is released when conn closes (deferred above).
	var exists bool
	if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)", p.template).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return nil
	}
	building := p.template + "_building"
	if _, err := conn.Exec(ctx, "DROP DATABASE IF EXISTS "+pgx.Identifier{building}.Sanitize()); err != nil {
		return err
	}
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{building}.Sanitize()); err != nil {
		return err
	}
	if err := migrate(ctx, p.url(building)); err != nil {
		return fmt.Errorf("migrate template: %w", err)
	}
	// Roles are server-wide; give the app role a known password on test servers only.
	if _, err := conn.Exec(ctx, "ALTER ROLE app_rw LOGIN PASSWORD 'test'"); err != nil {
		return err
	}
	// Renamed only once fully migrated, so a crashed run never leaves a half-built template.
	_, err = conn.Exec(ctx, fmt.Sprintf("ALTER DATABASE %s RENAME TO %s",
		pgx.Identifier{building}.Sanitize(), pgx.Identifier{p.template}.Sanitize()))
	return err
}

// Terminate stops the fallback container; a shared server is left running.
func (p *Postgres) Terminate(ctx context.Context) error {
	if p.container == nil {
		return nil
	}
	return p.container.Terminate(ctx)
}

// Database is one test's own database.
type Database struct {
	OwnerURL string // app_owner: migrations, backfills, test setup
	AppURL   string // app_rw: what the code under test uses
}

// DB clones the template into a fresh database for t and drops it at cleanup.
func (p *Postgres) DB(t testing.TB) Database {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	name := fmt.Sprintf("t_%d_%d_%s", os.Getpid(), dbSeq.Add(1), sanitize(t.Name()))
	if err := p.exec(ctx, fmt.Sprintf("CREATE DATABASE %s TEMPLATE %s",
		pgx.Identifier{name}.Sanitize(), pgx.Identifier{p.template}.Sanitize())); err != nil {
		t.Fatalf("clone template: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := p.exec(ctx, "DROP DATABASE "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)"); err != nil {
			t.Logf("drop test database: %v", err)
		}
	})
	owner := p.url(name)
	app := *p.baseURL
	app.Path = "/" + name
	app.User = url.UserPassword("app_rw", "test")
	return Database{OwnerURL: owner, AppURL: app.String()}
}

func (p *Postgres) url(db string) string {
	u := *p.baseURL
	u.Path = "/" + db
	return u.String()
}

func (p *Postgres) exec(ctx context.Context, sql string) error {
	conn, err := pgx.Connect(ctx, p.url("postgres"))
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }() // the lock (if any) goes with the connection
	_, err = conn.Exec(ctx, sql)
	return err
}

func sanitize(name string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(name) {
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
