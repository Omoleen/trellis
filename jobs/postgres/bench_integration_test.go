//go:build integration

package postgres_test

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/jobs"
	"github.com/omoleen/trellis/jobs/postgres"
)

type benchJob struct {
	N int `json:"n"`
}

func (benchJob) Kind() string { return "bench.write" }

// Phase 3 benchmark: jobs per second through River with completion in the
// handler's transaction, each job writing one row as its domain role.
//
//	go test -tags=integration -run '^$' -bench JobThroughput ./jobs/postgres
func BenchmarkJobThroughput(b *testing.B) {
	db := pg.DB(b)
	pool, err := database.NewPool(context.Background(), db.AppURL, "bench", 20, 2)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(pool.Close)
	billing := database.NewTxManager(pool, nil, "billing_rw", false)
	q := jobs.New(slog.New(slog.DiscardHandler), time.Now)
	var done atomic.Int64
	jobs.Handle(q, jobs.HandlerOptions{Tx: billing}, func(ctx context.Context, _ auth.Principal, job jobs.Job[benchJob]) error {
		if err := writeCrashEffect(ctx, billing, job.ID.String()); err != nil {
			return err
		}
		done.Add(1)
		return nil
	})
	queues := []jobs.QueueConfig{{Name: jobs.DefaultQueue, MaxWorkers: 16}}
	d, err := postgres.New(pool, q, queues, true)
	if err != nil {
		b.Fatal(err)
	}
	q.Attach(d)
	tenant := uuid.New()
	by := auth.Principal{ActorID: uuid.New(), TenantID: tenant, Kind: auth.KindUser}
	n := max(b.N, 200)
	if err := billing.WithinTx(context.Background(), database.Tenant(tenant), func(ctx context.Context) error {
		for i := range n {
			if err := jobs.Enqueue(ctx, q, by, benchJob{N: i}, jobs.EnqueueOptions{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	start := time.Now()
	ran := make(chan error, 1)
	go func() { ran <- d.Run(nil, q.Deliver) }()
	for done.Load() < int64(n) {
		time.Sleep(5 * time.Millisecond)
	}
	elapsed := time.Since(start)
	b.StopTimer()
	b.ReportMetric(float64(n)/elapsed.Seconds(), "jobs/s")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = d.Stop(ctx)
	<-ran
}
