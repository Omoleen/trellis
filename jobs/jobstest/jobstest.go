// Package jobstest is the conformance suite every queue driver passes (B2):
// the guarantees J1-J9 tested through the jobs API, so a handler written for
// one backend runs unchanged on another.
package jobstest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/jobs"
	"github.com/omoleen/trellis/testkit"
)

// Fixture is the domain schema the suite needs, applied after the core
// migrations: a billing domain with its role and one tenant table.
const Fixture = `
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'billing_rw') THEN CREATE ROLE billing_rw NOLOGIN; END IF;
END $$;
GRANT billing_rw TO app_rw;
GRANT platform_client TO billing_rw;
CREATE SCHEMA billing;
GRANT USAGE ON SCHEMA billing TO billing_rw;
CREATE TABLE billing.effects (
    tenant_id UUID NOT NULL,
    key       TEXT NOT NULL
);
ALTER TABLE billing.effects ENABLE ROW LEVEL SECURITY;
ALTER TABLE billing.effects FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON billing.effects
    USING      (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
GRANT SELECT, INSERT ON billing.effects TO billing_rw;`

// Env is one running queue: handlers registered, driver consuming.
type Env struct {
	Queue   *jobs.Queue
	Billing *database.TxManager // the billing domain's manager (role billing_rw)
}

// Factory builds a running Env for t: it creates the queue, calls register
// so the test can add its handlers, then attaches and starts the driver, and
// stops it at cleanup.
type Factory func(t *testing.T, register func(q *jobs.Queue, billing *database.TxManager)) Env

// Job is the suite's one payload type; each scenario registers its own kind.
type Job struct {
	K   string `json:"k"`
	Key string `json:"key"`
}

func (j Job) Kind() string { return "jobstest." + j.K }

// recorder collects what handlers saw.
type recorder struct {
	mu   sync.Mutex
	runs []run
}

type run struct {
	key      string
	attempt  int
	tenant   uuid.UUID
	hasScope bool
	inTx     bool
	role     string
	actor    uuid.UUID
}

func (r *recorder) add(x run) { r.mu.Lock(); r.runs = append(r.runs, x); r.mu.Unlock() }
func (r *recorder) all() []run {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]run(nil), r.runs...)
}

func see(ctx context.Context, billing *database.TxManager, job jobs.Job[Job]) run {
	x := run{key: job.Args.Key, attempt: job.Attempt, inTx: database.InTx(ctx), actor: job.ActorID}
	x.tenant, x.hasScope = database.CurrentTenant(ctx)
	if x.inTx {
		_ = billing.Conn(ctx).QueryRow(ctx, `SELECT current_user`).Scan(&x.role)
	}
	return x
}

func enqueue(t *testing.T, env Env, tenant uuid.UUID, job Job, opts jobs.EnqueueOptions, commit bool) {
	t.Helper()
	by := auth.Principal{ActorID: uuid.New(), TenantID: tenant, Kind: auth.KindUser}
	scope := database.Platform()
	if tenant != uuid.Nil {
		scope = database.Tenant(tenant)
	}
	errRollback := errors.New("roll back")
	err := env.Billing.WithinTx(context.Background(), scope, func(ctx context.Context) error {
		if err := jobs.Enqueue(ctx, env.Queue, by, job, opts); err != nil {
			return err
		}
		if !commit {
			return errRollback
		}
		return nil
	})
	if commit && err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if !commit && !errors.Is(err, errRollback) {
		t.Fatalf("enqueue (rolled back): %v", err)
	}
}

func effects(t *testing.T, env Env, tenant uuid.UUID) []string {
	t.Helper()
	var keys []string
	err := env.Billing.ReadTx(context.Background(), database.Tenant(tenant), func(ctx context.Context) error {
		rows, err := env.Billing.Conn(ctx).Query(ctx, `SELECT key FROM billing.effects ORDER BY key`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var k string
			if err := rows.Scan(&k); err != nil {
				return err
			}
			keys = append(keys, k)
		}
		return rows.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
	return keys
}

func writeEffect(ctx context.Context, billing *database.TxManager, key string) error {
	_, err := billing.Conn(ctx).Exec(ctx,
		`INSERT INTO billing.effects (tenant_id, key) VALUES (NULLIF(current_setting('app.tenant_id', true), '')::uuid, $1)`, key)
	return err
}

// settle enqueues a marker job and waits for it: time for anything enqueued
// earlier to have run on a worker that was free. It orders nothing; a test
// that needs a job to have run waits for that job first.
func settle(t *testing.T, env Env, marker *atomic.Bool, tenant uuid.UUID) {
	t.Helper()
	enqueue(t, env, tenant, Job{K: "marker"}, jobs.EnqueueOptions{}, true)
	testkit.Eventually(t, 30*time.Second, func() (bool, error) { return marker.Load(), nil })
}

const timeout = 60 * time.Second // covers one backend retry (River: about 1s backoff plus its scheduler interval)

// Run runs every scenario against the driver f builds.
func Run(t *testing.T, f Factory) {
	t.Run("a job for now starts promptly", func(t *testing.T) {
		t.Parallel()
		ran := make(chan time.Time, 1)
		env := f(t, func(q *jobs.Queue, billing *database.TxManager) {
			jobs.HandleKind(q, "jobstest.prompt", jobs.HandlerOptions{Tx: billing}, func(context.Context, auth.Principal, jobs.Job[Job]) error {
				ran <- time.Now()
				return nil
			})
		})
		// Five in a row, each after the last ran: a driver that parks jobs
		// until a periodic pass (River's scheduler runs every 5s) makes at
		// least one wait past 2s. Not a latency target.
		for i := range 5 {
			committed := time.Now()
			enqueue(t, env, uuid.New(), Job{K: "prompt", Key: fmt.Sprint(i)}, jobs.EnqueueOptions{}, true)
			select {
			case at := <-ran:
				if waited := at.Sub(committed); waited > 2*time.Second {
					t.Fatalf("job %d started %s after its transaction committed, want within 2s", i, waited)
				}
			case <-time.After(timeout):
				t.Fatalf("job %d never ran", i)
			}
		}
	})

	t.Run("a committed job runs once as its domain role in its tenant", func(t *testing.T) {
		t.Parallel()
		var rec recorder
		var marker atomic.Bool
		env := f(t, func(q *jobs.Queue, billing *database.TxManager) {
			jobs.HandleKind(q, "jobstest.ok", jobs.HandlerOptions{Tx: billing}, func(ctx context.Context, p auth.Principal, job jobs.Job[Job]) error {
				rec.add(see(ctx, billing, job))
				return writeEffect(ctx, billing, job.Args.Key)
			})
			markerHandler(q, billing, &marker)
		})
		tenant := uuid.New()
		enqueue(t, env, tenant, Job{K: "ok", Key: "a"}, jobs.EnqueueOptions{}, true)
		testkit.Eventually(t, timeout, func() (bool, error) { return len(effects(t, env, tenant)) == 1, nil })
		settle(t, env, &marker, tenant)
		runs := rec.all()
		if len(runs) != 1 {
			t.Fatalf("ran %d times, want once", len(runs))
		}
		r := runs[0]
		if !r.inTx || !r.hasScope || r.tenant != tenant || r.role != "billing_rw" || r.attempt != 1 {
			t.Fatalf("handler context = %+v, want a billing_rw transaction in tenant %s, attempt 1", r, tenant)
		}
	})

	t.Run("a rolled-back enqueue never runs", func(t *testing.T) {
		t.Parallel()
		var ran, marker atomic.Bool
		env := f(t, func(q *jobs.Queue, billing *database.TxManager) {
			jobs.HandleKind(q, "jobstest.rolled", jobs.HandlerOptions{Tx: billing}, func(context.Context, auth.Principal, jobs.Job[Job]) error {
				ran.Store(true)
				return nil
			})
			markerHandler(q, billing, &marker)
		})
		tenant := uuid.New()
		enqueue(t, env, tenant, Job{K: "rolled"}, jobs.EnqueueOptions{}, false)
		settle(t, env, &marker, tenant)
		if ran.Load() {
			t.Fatal("a job from a rolled-back transaction ran")
		}
	})

	t.Run("a second insert with the same dedup key is dropped", func(t *testing.T) {
		t.Parallel()
		var runs atomic.Int32
		var markerDone atomic.Bool
		env := f(t, func(q *jobs.Queue, billing *database.TxManager) {
			jobs.HandleKind(q, "jobstest.dedup", jobs.HandlerOptions{Tx: billing}, func(context.Context, auth.Principal, jobs.Job[Job]) error {
				runs.Add(1)
				return nil
			})
			markerHandler(q, billing, &markerDone)
		})
		tenant := uuid.New()
		for range 3 {
			enqueue(t, env, tenant, Job{K: "dedup", Key: "same"}, jobs.EnqueueOptions{DedupKey: "invoice-7:reminder"}, true)
		}
		// Workers run in parallel, so the marker alone does not prove the
		// job had its turn: wait for the one run, then give a duplicate time.
		testkit.Eventually(t, timeout, func() (bool, error) { return runs.Load() >= 1, nil })
		settle(t, env, &markerDone, tenant)
		if got := runs.Load(); got != 1 {
			t.Fatalf("ran %d times, want once", got)
		}
	})

	t.Run("a failure after the handler's write leaves exactly one effect", func(t *testing.T) {
		t.Parallel()
		var marker atomic.Bool
		var rec recorder
		env := f(t, func(q *jobs.Queue, billing *database.TxManager) {
			jobs.HandleKind(q, "jobstest.flaky", jobs.HandlerOptions{Tx: billing}, func(ctx context.Context, _ auth.Principal, job jobs.Job[Job]) error {
				rec.add(see(ctx, billing, job))
				if err := writeEffect(ctx, billing, job.Args.Key); err != nil {
					return err
				}
				if job.Attempt == 1 {
					return errors.New("crashed after the write") // the write and the completion roll back together
				}
				return nil
			})
			markerHandler(q, billing, &marker)
		})
		tenant := uuid.New()
		enqueue(t, env, tenant, Job{K: "flaky", Key: "once"}, jobs.EnqueueOptions{}, true)
		testkit.Eventually(t, timeout, func() (bool, error) { return len(effects(t, env, tenant)) == 1, nil })
		settle(t, env, &marker, tenant)
		if got := effects(t, env, tenant); len(got) != 1 {
			t.Fatalf("effects = %v, want exactly one", got)
		}
		if runs := rec.all(); len(runs) != 2 || runs[1].attempt != 2 {
			t.Fatalf("runs = %+v, want two attempts", runs)
		}
	})

	t.Run("permanent errors are not retried, transient ones are", func(t *testing.T) {
		t.Parallel()
		cases := map[string]struct {
			err   error
			retry bool
		}{
			"invalid":   {apperr.Invalid("bad payload"), false},
			"notfound":  {apperr.NotFound("gone"), false},
			"forbidden": {apperr.Forbidden("no"), false},
			"conflict":  {apperr.Conflict("already paid"), false},
			"stale":     {apperr.Stale("modified"), true},
			"unavail":   {apperr.Unavailable("down", nil), true},
			"plain":     {errors.New("timeout talking to x"), true},
			"panic":     {nil, true},
		}
		var mu sync.Mutex
		attempts := map[string]int{}
		var marker atomic.Bool
		env := f(t, func(q *jobs.Queue, billing *database.TxManager) {
			for name, c := range cases {
				jobs.HandleKind(q, "jobstest.err_"+name, jobs.HandlerOptions{Tx: billing}, func(_ context.Context, _ auth.Principal, job jobs.Job[Job]) error {
					mu.Lock()
					attempts[name]++
					mu.Unlock()
					if job.Attempt > 1 {
						return nil // a retry succeeds
					}
					if name == "panic" {
						panic("handler bug")
					}
					return c.err
				})
			}
			markerHandler(q, billing, &marker)
		})
		tenant := uuid.New()
		for name := range cases {
			enqueue(t, env, tenant, Job{K: "err_" + name}, jobs.EnqueueOptions{}, true)
		}
		testkit.Eventually(t, timeout, func() (bool, error) {
			mu.Lock()
			defer mu.Unlock()
			for name, c := range cases {
				if c.retry && attempts[name] < 2 {
					return false, nil
				}
			}
			return true, nil
		})
		settle(t, env, &marker, tenant)
		mu.Lock()
		defer mu.Unlock()
		for name, c := range cases {
			want := 1
			if c.retry {
				want = 2
			}
			if attempts[name] != want {
				t.Errorf("%s: %d attempts, want %d", name, attempts[name], want)
			}
		}
	})

	t.Run("external handlers run outside a transaction", func(t *testing.T) {
		t.Parallel()
		var rec recorder
		env := f(t, func(q *jobs.Queue, billing *database.TxManager) {
			jobs.HandleKind(q, "jobstest.external", jobs.HandlerOptions{Tx: billing, External: true, Queue: "external"}, func(ctx context.Context, _ auth.Principal, job jobs.Job[Job]) error {
				rec.add(see(ctx, billing, job))
				return nil
			})
		})
		enqueue(t, env, uuid.New(), Job{K: "external"}, jobs.EnqueueOptions{}, true)
		testkit.Eventually(t, timeout, func() (bool, error) { return len(rec.all()) == 1, nil })
		if r := rec.all()[0]; r.inTx {
			t.Fatal("an external handler ran inside a transaction (J3)")
		}
	})

	t.Run("a platform job runs in no tenant", func(t *testing.T) {
		t.Parallel()
		var rec recorder
		env := f(t, func(q *jobs.Queue, billing *database.TxManager) {
			jobs.HandleKind(q, "jobstest.platform", jobs.HandlerOptions{Tx: billing}, func(ctx context.Context, _ auth.Principal, job jobs.Job[Job]) error {
				rec.add(see(ctx, billing, job))
				return nil
			})
		})
		enqueue(t, env, uuid.Nil, Job{K: "platform"}, jobs.EnqueueOptions{}, true)
		testkit.Eventually(t, timeout, func() (bool, error) { return len(rec.all()) == 1, nil })
		if r := rec.all()[0]; !r.inTx || r.hasScope {
			t.Fatalf("platform job context = %+v, want a transaction with no tenant (J9)", r)
		}
	})

	t.Run("a delayed job waits for its time", func(t *testing.T) {
		t.Parallel()
		var ranAt atomic.Int64
		env := f(t, func(q *jobs.Queue, billing *database.TxManager) {
			jobs.HandleKind(q, "jobstest.delayed", jobs.HandlerOptions{Tx: billing}, func(context.Context, auth.Principal, jobs.Job[Job]) error {
				ranAt.Store(time.Now().UnixNano())
				return nil
			})
		})
		runAt := time.Now().Add(3 * time.Second)
		enqueue(t, env, uuid.New(), Job{K: "delayed"}, jobs.EnqueueOptions{RunAt: runAt}, true)
		testkit.Eventually(t, timeout, func() (bool, error) { return ranAt.Load() != 0, nil })
		if got := time.Unix(0, ranAt.Load()); got.Before(runAt) {
			t.Fatalf("ran %s before its time", runAt.Sub(got))
		}
	})

	t.Run("a job runs only on a worker that consumes its queue", func(t *testing.T) {
		t.Parallel()
		var reports, marker atomic.Bool
		env := f(t, func(q *jobs.Queue, billing *database.TxManager) {
			// Factories consume "default" and "external" only, as a worker
			// deployment without WORKER_QUEUES "reports" would.
			jobs.HandleKind(q, "jobstest.report", jobs.HandlerOptions{Tx: billing, Queue: "reports"}, func(context.Context, auth.Principal, jobs.Job[Job]) error {
				reports.Store(true)
				return nil
			})
			markerHandler(q, billing, &marker)
		})
		tenant := uuid.New()
		enqueue(t, env, tenant, Job{K: "report"}, jobs.EnqueueOptions{}, true)
		settle(t, env, &marker, tenant)
		if reports.Load() {
			t.Fatal("a reports job ran on a worker that does not consume the reports queue")
		}
	})

	t.Run("enqueue refuses work outside a transaction or for another tenant", func(t *testing.T) {
		t.Parallel()
		env := f(t, func(q *jobs.Queue, billing *database.TxManager) {
			jobs.HandleKind(q, "jobstest.guard", jobs.HandlerOptions{Tx: billing}, func(context.Context, auth.Principal, jobs.Job[Job]) error { return nil })
		})
		by := auth.Principal{ActorID: uuid.New(), TenantID: uuid.New()}
		if err := jobs.Enqueue(context.Background(), env.Queue, by, Job{K: "guard"}, jobs.EnqueueOptions{}); err == nil ||
			!strings.Contains(err.Error(), "outside a transaction") {
			t.Fatalf("outside a transaction: %v (J1)", err)
		}
		err := env.Billing.WithinTx(context.Background(), database.Tenant(uuid.New()), func(ctx context.Context) error {
			return jobs.Enqueue(ctx, env.Queue, by, Job{K: "guard"}, jobs.EnqueueOptions{})
		})
		if err == nil || !strings.Contains(err.Error(), "tenant") {
			t.Fatalf("another tenant's principal: %v (J9)", err)
		}
		err = env.Billing.WithinTx(context.Background(), database.Tenant(by.TenantID), func(ctx context.Context) error {
			return jobs.Enqueue(ctx, env.Queue, by, Job{K: "never_registered"}, jobs.EnqueueOptions{})
		})
		if err == nil || !strings.Contains(err.Error(), "no handler registered") {
			t.Fatalf("a kind with no handler: %v", err)
		}
	})
}

func markerHandler(q *jobs.Queue, billing *database.TxManager, done *atomic.Bool) {
	jobs.HandleKind(q, "jobstest.marker", jobs.HandlerOptions{Tx: billing}, func(context.Context, auth.Principal, jobs.Job[Job]) error {
		done.Store(true)
		return nil
	})
}
