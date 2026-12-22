//go:build integration

package memory_test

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
	"github.com/omoleen/trellis/jobs/memory"
	"github.com/omoleen/trellis/migrate"
	"github.com/omoleen/trellis/migrations"
	"github.com/omoleen/trellis/testkit"
)

var pg *testkit.Postgres

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	pg, err = testkit.StartPostgres(ctx, testkit.PostgresOptions{Image: "postgres:17", TemplateKey: "jobs-postgres-v1",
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
		}})
	if err != nil {
		log.Fatal(err)
	}
	code := m.Run()
	_ = pg.Terminate(ctx)
	os.Exit(code)
}

func TestConformance(t *testing.T) {
	jobstest.Run(t, func(t *testing.T, register func(q *jobs.Queue, billing *database.TxManager)) jobstest.Env {
		pool, err := database.NewPool(context.Background(), pg.DB(t).AppURL, "memory-jobs", 6, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		billing := database.NewTxManager(pool, nil, "billing_rw", false)
		q := jobs.New(slog.New(slog.DiscardHandler), time.Now)
		register(q, billing)
		d := memory.New()
		q.Attach(d)
		go func() {
			_ = d.Run([]jobs.QueueConfig{{Name: "default", MaxWorkers: 4}, {Name: "external", MaxWorkers: 2}}, q.Deliver)
		}()
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = d.Stop(ctx)
		})
		return jobstest.Env{Queue: q, Billing: billing}
	})
}
