//go:build integration

package postgres_test

import (
	"context"
	"database/sql"
	"log"
	"log/slog"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/jobs"
	"github.com/omoleen/trellis/jobs/jobstest"
	"github.com/omoleen/trellis/jobs/postgres"
	"github.com/omoleen/trellis/migrate"
	"github.com/omoleen/trellis/migrations"
	"github.com/omoleen/trellis/testkit"
)

var pg *testkit.Postgres

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	pg, err = testkit.StartPostgres(ctx, testkit.PostgresOptions{
		Image: "postgres:17", TemplateKey: "jobs-postgres-v1",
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

func factory(t *testing.T, register func(q *jobs.Queue, billing *database.TxManager)) jobstest.Env {
	t.Helper()
	ctx := context.Background()
	pool, err := database.NewPool(ctx, pg.DB(t).AppURL, "jobs-test", 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	billing := database.NewTxManager(pool, nil, "billing_rw", false)
	q := jobs.New(slog.New(slog.DiscardHandler), time.Now)
	register(q, billing)
	d, err := postgres.New(pool, q.Kinds(), []jobs.QueueConfig{{Name: "default", MaxWorkers: 4}, {Name: "external", MaxWorkers: 2}}, true)
	if err != nil {
		t.Fatal(err)
	}
	q.Attach(d)
	done := make(chan error, 1)
	go func() { done <- d.Run(nil, q.Deliver) }()
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := d.Stop(stopCtx); err != nil {
			t.Errorf("stop: %v", err)
		}
		if err := <-done; err != nil {
			t.Errorf("run: %v", err)
		}
	})
	return jobstest.Env{Queue: q, Billing: billing}
}

func TestConformance(t *testing.T) {
	jobstest.Run(t, factory)
}
