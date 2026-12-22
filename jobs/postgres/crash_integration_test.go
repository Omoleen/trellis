//go:build integration

package postgres_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/jobs"
	"github.com/omoleen/trellis/jobs/postgres"
	"github.com/omoleen/trellis/testkit"
)

type crashJob struct {
	Key string `json:"key"`
}

func (crashJob) Kind() string { return "crashtest.write" }

// crashWorld is one process's queue, handler and driver for the crash test.
func crashWorld(t *testing.T, url string, consume bool, handle func(ctx context.Context, billing *database.TxManager, job jobs.Job[crashJob]) error) (*jobs.Queue, *database.TxManager) {
	t.Helper()
	pool, err := database.NewPool(context.Background(), url, "crash-test", 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	billing := database.NewTxManager(pool, nil, "billing_rw", false)
	q := jobs.New(slog.New(slog.DiscardHandler), time.Now)
	jobs.Handle(q, jobs.HandlerOptions{Tx: billing, Timeout: 2 * time.Second}, func(ctx context.Context, _ auth.Principal, job jobs.Job[crashJob]) error {
		return handle(ctx, billing, job)
	})
	d, err := postgres.New(pool, q, []jobs.QueueConfig{{Name: "default", MaxWorkers: 2}}, consume)
	if err != nil {
		t.Fatal(err)
	}
	q.Attach(d)
	if consume {
		done := make(chan error, 1)
		go func() { done <- d.Run(nil, q.Deliver) }()
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = d.Stop(ctx)
			<-done
		})
	}
	return q, billing
}

func writeCrashEffect(ctx context.Context, billing *database.TxManager, key string) error {
	_, err := billing.Conn(ctx).Exec(ctx,
		`INSERT INTO billing.effects (tenant_id, key) VALUES (NULLIF(current_setting('app.tenant_id', true), '')::uuid, $1)`, key)
	return err
}

// The child: a worker that writes the job's effect, says so, and hangs
// before committing, until it is killed.
func TestCrashChildWorker(t *testing.T) {
	if !testkit.IsTestProcess() {
		t.Skip("run by TestAWorkerKilledMidJobLeavesOneEffect")
	}
	crashWorld(t, os.Getenv("CRASH_DB"), true, func(ctx context.Context, billing *database.TxManager, job jobs.Job[crashJob]) error {
		if err := writeCrashEffect(ctx, billing, job.Args.Key); err != nil {
			return err
		}
		fmt.Println("WROTE")
		select {} // killed here: the write is never committed
	})
	select {}
}

// §11.7a, worker killed mid-job: the process dies (SIGKILL) between the
// handler's write and its commit. The job runs again on another worker and
// its effect exists exactly once (J2).
func TestAWorkerKilledMidJobLeavesOneEffect(t *testing.T) {
	t.Parallel()
	db := pg.DB(t)
	tenant := uuid.New()
	q, billing := crashWorld(t, db.AppURL, false, nil)
	by := auth.Principal{ActorID: uuid.New(), TenantID: tenant, Kind: auth.KindUser}
	if err := billing.WithinTx(context.Background(), database.Tenant(tenant), func(ctx context.Context) error {
		return jobs.Enqueue(ctx, q, by, crashJob{Key: "once"}, jobs.EnqueueOptions{})
	}); err != nil {
		t.Fatal(err)
	}

	child := testkit.StartTestProcess(t, "TestCrashChildWorker", "CRASH_DB="+db.AppURL)
	child.WaitFor(t, "WROTE", 30*time.Second)
	child.Kill()

	owner := pool(t, db.OwnerURL)
	var state string
	if err := owner.QueryRow(context.Background(), `SELECT state::text FROM river.river_job WHERE kind = 'crashtest.write'`).Scan(&state); err != nil || state != "running" {
		t.Fatalf("after the crash the job is %q (%v), want running: nobody completed or failed it", state, err)
	}

	// A surviving worker. River rescues the job once it has been running for
	// longer than the handler's timeout plus a margin, then runs it again.
	var mu sync.Mutex
	var attempts []int
	crashWorld(t, db.AppURL, true, func(ctx context.Context, billing *database.TxManager, job jobs.Job[crashJob]) error {
		mu.Lock()
		attempts = append(attempts, job.Attempt)
		mu.Unlock()
		return writeCrashEffect(ctx, billing, job.Args.Key)
	})
	testkit.Eventually(t, 3*time.Minute, func() (bool, error) {
		var n int
		err := owner.QueryRow(context.Background(), `SELECT count(*) FROM river.river_job WHERE kind = 'crashtest.write' AND state = 'completed'`).Scan(&n)
		return n == 1, err
	})
	var effects int
	if err := owner.QueryRow(context.Background(), `SELECT count(*) FROM billing.effects WHERE tenant_id = $1`, tenant).Scan(&effects); err != nil || effects != 1 {
		t.Fatalf("%d effects (%v), want exactly one", effects, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(attempts) != 1 || attempts[0] < 2 {
		t.Fatalf("attempts = %v, want one run that is the job's second attempt", attempts)
	}
}

func pool(t *testing.T, url string) *pgxpool.Pool {
	t.Helper()
	p, err := pgxpool.New(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

type sendJob struct {
	To string `json:"to"`
}

func (sendJob) Kind() string { return "crashtest.send" }

// sendWorld is a worker with one External handler; send is the provider
// call, given the idempotency key the platform passes (the job's ID).
func sendWorld(t *testing.T, url string, consume bool, send func(key string)) (*jobs.Queue, *database.TxManager) {
	t.Helper()
	pool, err := database.NewPool(context.Background(), url, "crash-test", 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	billing := database.NewTxManager(pool, nil, "billing_rw", false)
	q := jobs.New(slog.New(slog.DiscardHandler), time.Now)
	jobs.Handle(q, jobs.HandlerOptions{Tx: billing, External: true, Queue: "external", Timeout: 2 * time.Second},
		func(_ context.Context, _ auth.Principal, job jobs.Job[sendJob]) error {
			send(job.ID.String())
			return nil
		})
	d, err := postgres.New(pool, q, []jobs.QueueConfig{{Name: "external", MaxWorkers: 1}}, consume)
	if err != nil {
		t.Fatal(err)
	}
	q.Attach(d)
	if consume {
		done := make(chan error, 1)
		go func() { done <- d.Run(nil, q.Deliver) }()
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = d.Stop(ctx)
			<-done
		})
	}
	return q, billing
}

// The child: the provider accepts the call, then the process dies before
// the job is marked complete.
func TestCrashChildSender(t *testing.T) {
	if !testkit.IsTestProcess() {
		t.Skip("run by TestACrashAfterAnExternalCallRetriesWithTheSameKey")
	}
	sendWorld(t, os.Getenv("CRASH_DB"), true, func(key string) {
		fmt.Println("SENT " + key)
		select {} // killed here, before completion
	})
	select {}
}

// §11.7a, crash between external effect and completion (J3): the effect
// happened, the completion did not. The job runs again and calls the
// provider with the same idempotency key, so the provider can drop it.
func TestACrashAfterAnExternalCallRetriesWithTheSameKey(t *testing.T) {
	t.Parallel()
	db := pg.DB(t)
	tenant := uuid.New()
	q, billing := sendWorld(t, db.AppURL, false, nil)
	by := auth.Principal{ActorID: uuid.New(), TenantID: tenant, Kind: auth.KindUser}
	if err := billing.WithinTx(context.Background(), database.Tenant(tenant), func(ctx context.Context) error {
		return jobs.Enqueue(ctx, q, by, sendJob{To: "a@example.com"}, jobs.EnqueueOptions{})
	}); err != nil {
		t.Fatal(err)
	}
	child := testkit.StartTestProcess(t, "TestCrashChildSender", "CRASH_DB="+db.AppURL)
	first := child.WaitForLine(t, "SENT ", 30*time.Second)
	child.Kill()

	var mu sync.Mutex
	var keys []string
	sendWorld(t, db.AppURL, true, func(key string) {
		mu.Lock()
		keys = append(keys, key)
		mu.Unlock()
	})
	owner := pool(t, db.OwnerURL)
	testkit.Eventually(t, 3*time.Minute, func() (bool, error) {
		var n int
		err := owner.QueryRow(context.Background(), `SELECT count(*) FROM river.river_job WHERE kind = 'crashtest.send' AND state = 'completed'`).Scan(&n)
		return n == 1, err
	})
	mu.Lock()
	defer mu.Unlock()
	if len(keys) != 1 || "SENT "+keys[0] != first {
		t.Fatalf("retried with keys %v after the crash sent %q: the provider cannot tell it is the same call", keys, first)
	}
}
