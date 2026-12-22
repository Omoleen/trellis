package app_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/omoleen/trellis/app"
)

// fake is a runner that records the order things happen in.
type fake struct {
	name    string
	log     *sequence
	startFn func() error
	stopped chan struct{}
	once    sync.Once
}

type sequence struct {
	mu  sync.Mutex
	seq []string
}

func (e *sequence) add(s string) { e.mu.Lock(); e.seq = append(e.seq, s); e.mu.Unlock() }
func (e *sequence) all() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.seq...)
}

func newFake(name string, log *sequence) *fake {
	f := &fake{name: name, log: log, stopped: make(chan struct{})}
	f.startFn = func() error { <-f.stopped; return nil }
	return f
}

func (f *fake) Name() string { return f.name }
func (f *fake) Start() error { return f.startFn() }
func (f *fake) Stop(ctx context.Context) error {
	f.log.add("stop " + f.name)
	f.once.Do(func() { close(f.stopped) })
	return nil
}

type closer struct{ log *sequence }

func (c closer) Close(context.Context) error { c.log.add("close"); return nil }

var budgets = app.Budgets{Intake: time.Second, Processing: time.Second, Close: time.Second}

func TestShutdownStopsIntakeThenProcessingThenCloses(t *testing.T) {
	t.Parallel()
	var log sequence
	http, queue := newFake("http", &log), newFake("queue", &log)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- app.Run(ctx, closer{&log}, app.Phases{Intake: []app.Runner{http}, Processing: []app.Runner{queue}}, budgets)
	}()
	cancel() // SIGTERM
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(log.all(), ","); got != "stop http,stop queue,close" {
		t.Fatalf("shutdown order = %s", got)
	}
}

func TestARunnerThatStopsOnItsOwnShutsEverythingDown(t *testing.T) {
	t.Parallel()
	var log sequence
	queue := newFake("queue", &log)
	crash := newFake("http", &log)
	crash.startFn = func() error { return errors.New("bind: address in use") }
	err := app.Run(context.Background(), closer{&log}, app.Phases{Intake: []app.Runner{crash}, Processing: []app.Runner{queue}}, budgets)
	if err == nil || !strings.Contains(err.Error(), "address in use") {
		t.Fatalf("got %v, want the runner's error", err)
	}
	if got := log.all(); len(got) == 0 || got[len(got)-1] != "close" {
		t.Fatalf("infra not closed last: %v", got)
	}
}

func TestARunnerReturningEarlyWithoutErrorIsAFailure(t *testing.T) {
	t.Parallel()
	var log sequence
	quiet := newFake("scheduler", &log)
	quiet.startFn = func() error { return nil }
	err := app.Run(context.Background(), closer{&log}, app.Phases{Intake: []app.Runner{quiet}}, budgets)
	if err == nil || !strings.Contains(err.Error(), "stopped before shutdown") {
		t.Fatalf("got %v", err)
	}
}

func TestAPanickingRunnerBecomesAnError(t *testing.T) {
	t.Parallel()
	var log sequence
	p := newFake("queue", &log)
	p.startFn = func() error { panic("nil pointer in driver") }
	err := app.Run(context.Background(), closer{&log}, app.Phases{Processing: []app.Runner{p}}, budgets)
	if err == nil || !strings.Contains(err.Error(), "panicked") {
		t.Fatalf("got %v", err)
	}
}

type stuck struct{ *fake }

func (s stuck) Stop(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }

func TestAStuckRunnerCannotHoldShutdownForever(t *testing.T) {
	t.Parallel()
	var log sequence
	s := stuck{newFake("http", &log)}
	s.startFn = func() error { <-s.stopped; return nil }
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	err := app.Run(ctx, closer{&log}, app.Phases{Intake: []app.Runner{s}}, app.Budgets{Intake: 50 * time.Millisecond, Close: time.Second})
	if err == nil || !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "still running after shutdown: [http]") {
		t.Fatalf("got %v, want the stop's deadline error and the stuck runner named", err)
	}
	// Intake budget (50ms) plus the grace for Start to return (Close, 1s): bounded, not forever.
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("shutdown took %s", elapsed)
	}
	if got := log.all(); len(got) == 0 || got[len(got)-1] != "close" {
		t.Fatalf("infra not closed after a stuck runner: %v", got)
	}
}
