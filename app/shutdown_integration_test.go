//go:build integration

package app_test

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/app"
	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/jobs"
	"github.com/omoleen/trellis/jobs/postgres"
	"github.com/omoleen/trellis/testkit"
)

type slowJob struct {
	N int `json:"n"`
}

func (slowJob) Kind() string { return "apptest.slow" }

// §11.7a, shutdown under load: SIGTERM while requests and jobs are in
// flight. Intake stops first; every request already in flight is answered
// and later ones are refused, never cut off; no running job is cancelled
// (J6): each one finishes and completes.
func TestShutdownUnderLoadAnswersEveryRequestAndCancelsNoJob(t *testing.T) {
	t.Parallel()
	db := pg.DB(t)
	p := pool(t, db.AppURL)
	owner := pool(t, db.OwnerURL)
	platform := database.NewTxManager(p, nil, "platform_rw", false)
	q := jobs.New(slog.New(slog.DiscardHandler), time.Now)
	var started, finished, cancelled atomic.Int32
	jobs.Handle(q, jobs.HandlerOptions{Tx: platform}, func(ctx context.Context, _ auth.Principal, _ jobs.Job[slowJob]) error {
		started.Add(1)
		select {
		case <-time.After(800 * time.Millisecond): // work that outlives the signal
			finished.Add(1)
			return nil
		case <-ctx.Done():
			cancelled.Add(1)
			return ctx.Err()
		}
	})
	queues := []jobs.QueueConfig{{Name: jobs.DefaultQueue, MaxWorkers: 10}}
	d, err := postgres.New(p, q, queues, true)
	if err != nil {
		t.Fatal(err)
	}
	q.Attach(d)
	by := auth.System("test", uuid.Nil, uuid.Nil)
	if err := platform.WithinTx(context.Background(), database.Platform(), func(ctx context.Context) error {
		for i := range 10 {
			if err := jobs.Enqueue(ctx, q, by, slowJob{N: i}, jobs.EnqueueOptions{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	inHandler := make(chan struct{}, 100)
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		inHandler <- struct{}{}
		time.Sleep(500 * time.Millisecond) // a request that outlives the signal
		w.WriteHeader(http.StatusOK)
	})
	httpRunner := app.NewHTTPRunner("127.0.0.1:0", handler)
	ctx, sigterm := context.WithCancel(context.Background())
	ran := make(chan error, 1)
	go func() {
		ran <- app.Run(ctx, nop{}, app.Phases{
			Intake:     []app.Runner{httpRunner},
			Processing: []app.Runner{app.NewQueueRunner(d, queues, q)},
		}, app.Budgets{Intake: 5 * time.Second, Processing: 10 * time.Second, Close: 2 * time.Second})
	}()
	url := "http://" + httpRunner.Addr().String() + "/"
	client := &http.Client{Timeout: 10 * time.Second}
	call := func() error {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
		res, err := client.Do(req)
		if err != nil {
			return err
		}
		_ = res.Body.Close()
		if res.StatusCode != http.StatusOK {
			return errors.New(res.Status)
		}
		return nil
	}

	testkit.Eventually(t, 30*time.Second, func() (bool, error) { return started.Load() == 10, nil }) // every job running
	var wg sync.WaitGroup
	inFlight := make([]error, 20)
	for i := range inFlight {
		wg.Go(func() { inFlight[i] = call() })
	}
	for range inFlight {
		<-inHandler // every request reached its handler
	}
	sigterm()
	wg.Wait()
	for i, err := range inFlight {
		if err != nil {
			t.Errorf("request %d, in flight at SIGTERM: %v; it must be answered", i, err)
		}
	}
	// After intake stopped, a new request is refused at once, never hung or cut.
	if err := call(); err == nil || !(errors.Is(err, syscall.ECONNREFUSED) || strings.Contains(err.Error(), "connection refused")) {
		t.Errorf("a request after shutdown began: %v, want connection refused", err)
	}
	if err := <-ran; err != nil {
		t.Fatalf("app.Run: %v", err)
	}
	if cancelled.Load() != 0 || finished.Load() != 10 {
		t.Fatalf("jobs: %d finished, %d cancelled; want all 10 finished and none cancelled", finished.Load(), cancelled.Load())
	}
	var completed int
	if err := owner.QueryRow(context.Background(), `SELECT count(*) FROM river.river_job WHERE kind = 'apptest.slow' AND state = 'completed'`).Scan(&completed); err != nil || completed != 10 {
		t.Fatalf("%d jobs completed in River (%v), want 10", completed, err)
	}
}
