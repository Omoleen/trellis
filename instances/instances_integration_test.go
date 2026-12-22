//go:build integration

package instances_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/instances"
	"github.com/omoleen/trellis/testkit"
)

type logBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuf) Write(p []byte) (int, error) { l.mu.Lock(); defer l.mu.Unlock(); return l.b.Write(p) }
func (l *logBuf) String() string              { l.mu.Lock(); defer l.mu.Unlock(); return l.b.String() }

func start(t *testing.T, pool *pgxpool.Pool, opts instances.Options, logs *logBuf) *instances.Registry {
	t.Helper()
	opts.Every = 200 * time.Millisecond
	r := instances.New(database.NewTxManager(pool, nil, "platform_rw", false), opts, slog.New(slog.NewTextHandler(logs, nil)))
	go func() { _ = r.Start() }()
	return r
}

func stop(t *testing.T, r *instances.Registry) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Stop(ctx); err != nil {
		t.Fatal(err)
	}
}

func newPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	p, err := database.NewPool(context.Background(), pg.DB(t).AppURL, "instances-test", 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func TestReplicasCountEachOtherAndALeavingReplicaIsGoneAtOnce(t *testing.T) {
	t.Parallel()
	p := newPool(t)
	var logs logBuf
	api1 := start(t, p, instances.Options{ID: "api-1", Role: "api", Version: "1.0"}, &logs)
	if got := api1.Live("api"); got != 1 {
		t.Fatalf("before any heartbeat a process counts itself: Live = %d", got)
	}
	api2 := start(t, p, instances.Options{ID: "api-2", Role: "api", Version: "1.1"}, &logs)
	worker := start(t, p, instances.Options{ID: "worker-1", Role: "worker", Version: "1.0"}, &logs)
	testkit.Eventually(t, 5*time.Second, func() (bool, error) {
		return api1.Live("api") == 2 && api1.Live("worker") == 1 && worker.Live("api") == 2, nil
	})
	stop(t, api2) // a clean shutdown deletes its row
	testkit.Eventually(t, 5*time.Second, func() (bool, error) { return api1.Live("api") == 1, nil })
	stop(t, api1)
	stop(t, worker)
}

func TestSilentReplicasStopCounting(t *testing.T) {
	t.Parallel()
	p := newPool(t)
	if _, err := p.Exec(context.Background(), `SET ROLE platform_rw; INSERT INTO platform.instances (id, role, version, heartbeat_at) VALUES ('crashed', 'api', '1.0', now() - interval '1 hour'), ('worker-live', 'worker', '1.0', now() + interval '1 hour'); RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	var logs logBuf
	r := start(t, p, instances.Options{ID: "api-1", Role: "api", Version: "1.0"}, &logs)
	defer stop(t, r)
	// The live worker row proves a heartbeat has counted the table; the
	// crashed api row must not count.
	testkit.Eventually(t, 5*time.Second, func() (bool, error) { return r.Live("worker") == 1, nil })
	if got := r.Live("api"); got != 1 {
		t.Fatalf("Live(api) = %d: a replica silent for an hour was counted", got)
	}
}

func TestBudgetWarningWhenLiveReplicasCanExceedIt(t *testing.T) {
	t.Parallel()
	p := newPool(t)
	var logs logBuf
	opts := instances.Options{Role: "api", Version: "1.0", Budget: 50, MaxConns: map[string]int32{"api": 20, "worker": 10}}
	a, b := opts, opts
	a.ID, b.ID = "api-a", "api-b"
	ra := start(t, p, a, &logs)
	defer stop(t, ra)
	testkit.Eventually(t, 5*time.Second, func() (bool, error) { return ra.Live("api") == 1, nil })
	if strings.Contains(logs.String(), "budget") {
		t.Fatalf("warned within budget (20 of 50): %s", logs.String())
	}
	rb := start(t, p, b, &logs)
	defer stop(t, rb)
	c := opts
	c.ID = "api-c"
	rc := start(t, p, c, &logs) // 3 × 20 = 60 > 50
	defer stop(t, rc)
	testkit.Eventually(t, 5*time.Second, func() (bool, error) {
		return strings.Contains(logs.String(), "more connections than the budget"), nil
	})
}
