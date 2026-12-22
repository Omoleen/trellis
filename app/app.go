package app

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"sync"
	"syscall"
	"time"
)

type Runner interface {
	Name() string
	Start() error                   // blocks until stopped or failed
	Stop(ctx context.Context) error // drains within ctx, then forces
}

type Phases struct {
	Intake     []Runner
	Processing []Runner
}

type Budgets struct {
	Intake, Processing, Close time.Duration
}

// Closer is what Run closes last: the app's Infra (pools, drivers, telemetry).
type Closer interface {
	Close(ctx context.Context) error
}

// Run starts every runner, waits for SIGTERM, SIGINT, ctx's end or a runner
// stopping on its own, then shuts down: intake first, then processing, each
// within its budget, then infra. Shutdown is bounded: a runner whose Start
// has not returned once its phase has stopped and the Close budget has passed
// is named in the error, and Run returns anyway, so the process can exit.
func Run(ctx context.Context, infra Closer, phases Phases, budgets Budgets) error {
	sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	type exit struct {
		name string
		err  error
	}
	all := append(append([]Runner{}, phases.Intake...), phases.Processing...)
	exits := make(chan exit, len(all))
	running := map[string]bool{}
	for _, r := range all {
		running[r.Name()] = true
		go func() { exits <- exit{r.Name(), guard(r)} }()
	}

	var errs []error
	finish := func(e exit, early bool) {
		delete(running, e.name)
		switch {
		case e.err != nil:
			errs = append(errs, fmt.Errorf("%s: %w", e.name, e.err))
		case early:
			errs = append(errs, fmt.Errorf("%s stopped before shutdown", e.name))
		}
	}
	select {
	case <-sigCtx.Done():
	case e := <-exits: // a runner failed or returned: the process shuts down
		finish(e, true)
	}
	stop() // restore default signal handling: a second signal kills the process

	// Shutdown runs on its own clock: the caller's context is done by now.
	base := context.WithoutCancel(ctx)
	errs = append(errs, stopPhase(base, phases.Intake, budgets.Intake), stopPhase(base, phases.Processing, budgets.Processing))
	grace := time.After(budgets.Close)
	for len(running) > 0 {
		select {
		case e := <-exits:
			finish(e, false)
		case <-grace:
			names := make([]string, 0, len(running))
			for n := range running {
				names = append(names, n)
			}
			sort.Strings(names)
			errs = append(errs, fmt.Errorf("runners still running after shutdown: %v", names))
			running = nil
		}
	}

	closeCtx, cancel := context.WithTimeout(base, budgets.Close)
	defer cancel()
	return errors.Join(append(errs, infra.Close(closeCtx))...)
}

func stopPhase(base context.Context, runners []Runner, budget time.Duration) error {
	ctx, cancel := context.WithTimeout(base, budget)
	defer cancel()
	errs := make([]error, len(runners))
	var wg sync.WaitGroup
	for i, r := range runners {
		wg.Go(func() {
			if err := r.Stop(ctx); err != nil {
				errs[i] = fmt.Errorf("stop %s: %w", r.Name(), err)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// guard runs r.Start, turning a panic into an error.
func guard(r Runner) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panicked: %v", p)
		}
	}()
	return r.Start()
}
