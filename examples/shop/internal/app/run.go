package app

import (
	"context"
	"fmt"
	"net/http"

	"github.com/omoleen/trellis/app"
	"github.com/omoleen/trellis/events"
	"github.com/omoleen/trellis/housekeeping"

	"github.com/omoleen/trellis/examples/shop/internal/config"
)

// RunAPI serves HTTP until SIGTERM.
func RunAPI(ctx context.Context, cfg config.Config) error {
	i, err := NewInfra(ctx, cfg)
	if err != nil {
		return err
	}
	handler, err := APIHandler(ctx, i)
	if err != nil {
		return err
	}
	return app.Run(ctx, i, app.Phases{
		Intake: []app.Runner{app.NewHTTPRunner(cfg.HTTPAddr, handler), i.Instances},
	}, budgets(cfg))
}

// APIHandler prepares everything the API does before serving: modules,
// their job kinds and subscriptions, the insert-only queue driver, and a
// cursor for every subscription. The cursor must exist before the API can
// publish: a subscription starts at "now", so events committed before its
// cursor existed (the API up, the worker not yet) would never be delivered.
func APIHandler(ctx context.Context, i *Infra) (http.Handler, error) {
	mods := Modules(i)
	RegisterWorkers(i, mods)
	if err := i.Attach(nil); err != nil {
		return nil, err
	}
	if err := events.NewDispatcher(i.Events, i.Platform, 1).EnsureCursors(ctx); err != nil {
		return nil, fmt.Errorf("event cursors: %w", err)
	}
	return Router(ctx, i, mods)
}

// RunWorker consumes WORKER_QUEUES, schedules periodic jobs and dispatches
// events until SIGTERM.
func RunWorker(ctx context.Context, cfg config.Config) error {
	i, err := NewInfra(ctx, cfg)
	if err != nil {
		return err
	}
	mods := Modules(i)
	reg := RegisterWorkers(i, mods)
	periodic := append(reg.Periodic, housekeeping.Register(i.Queue, i.Platform, housekeeping.Options{}, i.Logger)...)
	queues, err := i.Queue.ParseQueues(cfg.WorkerQueues)
	if err != nil {
		return fmt.Errorf("WORKER_QUEUES: %w", err)
	}
	if err := i.Attach(queues); err != nil {
		return err
	}
	dispatcher := events.NewDispatcher(i.Events, i.Platform, 100)
	return app.Run(ctx, i, app.Phases{
		Intake: []app.Runner{app.NewSchedulerRunner(i.DB, i.Platform, i.Queue, periodic, i.Logger), i.Instances},
		Processing: []app.Runner{
			app.NewQueueRunner(i.QueueDriver, queues, i.Queue),
			app.NewDispatcherRunner(i.DB, dispatcher, i.Logger),
		},
	}, budgets(cfg))
}

func budgets(cfg config.Config) app.Budgets {
	return app.Budgets{Intake: cfg.ShutdownIntake, Processing: cfg.ShutdownProcessing, Close: cfg.ShutdownClose}
}
