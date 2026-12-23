//go:build integration

package app_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omoleen/trellis/app"
	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/events"
	"github.com/omoleen/trellis/jobs"
	"github.com/omoleen/trellis/jobs/postgres"
	"github.com/omoleen/trellis/testkit"
)

type tick struct {
	Window time.Time `json:"window"`
}

func (tick) Kind() string { return "apptest.tick" }

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}
func (l *lockedBuffer) String() string { l.mu.Lock(); defer l.mu.Unlock(); return l.b.String() }

func pool(t *testing.T, url string) *pgxpool.Pool {
	t.Helper()
	p, err := database.NewPool(context.Background(), url, "app-test", 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

// scheduler starts one replica's scheduler with an insert-only driver.
func scheduler(t *testing.T, p *pgxpool.Pool, logs *lockedBuffer) *app.SchedulerRunner {
	t.Helper()
	q := jobs.New(slog.New(slog.DiscardHandler), time.Now)
	platform := database.NewTxManager(p, nil, "platform_rw", false)
	jobs.Handle(q, jobs.HandlerOptions{Tx: platform}, func(context.Context, auth.Principal, jobs.Job[tick]) error { return nil })
	d, err := postgres.New(p, q, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	q.Attach(d)
	s := app.NewSchedulerRunner(p, platform, q,
		[]jobs.Periodic{{Name: "apptest.tick", Every: time.Second, Args: func(w time.Time) jobs.Args { return tick{Window: w} }}},
		slog.New(slog.NewTextHandler(logs, nil)))
	go func() { _ = s.Start() }()
	return s
}

func windows(t *testing.T, p *pgxpool.Pool) (jobs, distinct int) {
	t.Helper()
	if err := p.QueryRow(context.Background(), `
		SELECT count(*), count(DISTINCT (args->>'m')::jsonb->>'dedup_key') FROM river.river_job WHERE kind = 'apptest.tick'`).
		Scan(&jobs, &distinct); err != nil {
		t.Fatal(err)
	}
	return jobs, distinct
}

func TestOneSchedulerLeadsAndEachWindowIsEnqueuedOnce(t *testing.T) {
	t.Parallel()
	p := pool(t, pg.DB(t).AppURL)
	var logs lockedBuffer
	a, b := scheduler(t, p, &logs), scheduler(t, p, &logs)
	testkit.Eventually(t, 15*time.Second, func() (bool, error) {
		_, n := windows(t, p)
		return n >= 3, nil
	})
	if got := strings.Count(logs.String(), "scheduler: leading"); got != 1 {
		t.Fatalf("%d replicas led, want 1:\n%s", got, logs.String())
	}
	if total, distinct := windows(t, p); total != distinct {
		t.Fatalf("%d jobs for %d windows: a window was enqueued twice", total, distinct)
	}
	stop(t, a, b)
}

func TestAStandbyTakesOverWhenTheLeaderStops(t *testing.T) {
	t.Parallel()
	p := pool(t, pg.DB(t).AppURL)
	var logs lockedBuffer
	first := scheduler(t, p, &logs)
	testkit.Eventually(t, 15*time.Second, func() (bool, error) { return strings.Contains(logs.String(), "scheduler: leading"), nil })
	second := scheduler(t, p, &logs)
	stop(t, first) // the leader's connection closes, and its lock with it
	testkit.Eventually(t, 20*time.Second, func() (bool, error) {
		return strings.Count(logs.String(), "scheduler: leading") == 2, nil
	})
	_, before := windows(t, p)
	testkit.Eventually(t, 15*time.Second, func() (bool, error) { _, n := windows(t, p); return n >= before+2, nil })
	stop(t, second)
}

func stop(t *testing.T, runners ...app.Runner) {
	t.Helper()
	for _, r := range runners {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := r.Stop(ctx); err != nil {
			t.Errorf("stop %s: %v", r.Name(), err)
		}
		cancel()
	}
}

type created struct {
	Total int64 `json:"total"`
}

func (created) EventType() string  { return "billing.invoice.created" }
func (created) SchemaVersion() int { return 1 }

type nop struct{}

func (nop) Close(context.Context) error { return nil }

// A worker as cmd/worker wires it: queue consumer and event dispatcher under
// app.Run. A published event is delivered without anyone calling the
// dispatcher, and SIGTERM (ctx) shuts the worker down cleanly.
func TestAWorkerDeliversEventsAndShutsDownCleanly(t *testing.T) {
	t.Parallel()
	url := pg.DB(t).AppURL
	p := pool(t, url)
	logger := slog.New(slog.DiscardHandler)
	billing := database.NewTxManager(p, nil, "billing_rw", false)
	q := jobs.New(logger, time.Now)
	bus := events.NewBus(q, p, time.Now, "billing")
	bus.Retain("billing.invoice.created") // through the log: this is the runner's dispatcher at work
	var delivered atomic.Int64
	bus.Subscribe(events.Subscription{EventType: "billing.invoice.created", Name: "billing.audit", Tx: billing,
		Handle: func(_ context.Context, _ auth.Principal, e events.Envelope) error {
			ev, err := events.Decode[created](e)
			if err != nil {
				return err
			}
			delivered.Store(ev.Total)
			return nil
		}})
	queues := []jobs.QueueConfig{{Name: "events", MaxWorkers: 2}}
	d, err := postgres.New(p, q, queues, true)
	if err != nil {
		t.Fatal(err)
	}
	q.Attach(d)
	dispatcher := events.NewDispatcher(bus, database.NewTxManager(p, nil, "platform_rw", false), 100)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- app.Run(ctx, nop{}, app.Phases{Processing: []app.Runner{
			app.NewQueueRunner(d, queues, q), app.NewDispatcherRunner(p, dispatcher, logger),
		}}, app.Budgets{Intake: 5 * time.Second, Processing: 10 * time.Second, Close: 5 * time.Second})
	}()

	tenant := uuid.New()
	// Give the dispatcher time to create its cursor ("now") before publishing.
	testkit.Eventually(t, 10*time.Second, func() (bool, error) {
		var n int
		err := p.QueryRow(context.Background(), `SELECT 1`).Scan(&n)
		return err == nil, err
	})
	by := auth.Principal{ActorID: uuid.New(), TenantID: tenant}
	publish := func() {
		if err := billing.WithinTx(context.Background(), database.Tenant(tenant), func(ctx context.Context) error {
			return events.Publish(ctx, bus, by, uuid.New(), 1, created{Total: 4200})
		}); err != nil {
			t.Fatal(err)
		}
	}
	publish()
	testkit.Eventually(t, 20*time.Second, func() (bool, error) {
		if delivered.Load() == 0 {
			publish() // the cursor may have started after the first publish ("now")
		}
		return delivered.Load() == 4200, nil
	})

	cancel() // SIGTERM
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("worker shutdown: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("worker did not shut down")
	}
}
