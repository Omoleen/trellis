package app

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omoleen/trellis/events"
)

// DispatcherRunner turns the event log into deliveries (§7.5). It wakes on
// NOTIFY platform_events (sent when a publishing transaction commits) and
// also polls, so a lost notification only delays a batch. Every replica runs
// one; cursor rows are claimed with SKIP LOCKED.
type DispatcherRunner struct {
	pool       *pgxpool.Pool
	dispatcher *events.Dispatcher
	logger     *slog.Logger
	poll       time.Duration
	stop       chan struct{}
	done       chan struct{}
}

func NewDispatcherRunner(pool *pgxpool.Pool, dispatcher *events.Dispatcher, logger *slog.Logger) *DispatcherRunner {
	return &DispatcherRunner{pool: pool, dispatcher: dispatcher, logger: logger, poll: time.Second,
		stop: make(chan struct{}), done: make(chan struct{})}
}

func (r *DispatcherRunner) Name() string { return "dispatcher" }

func (r *DispatcherRunner) Start() error {
	defer close(r.done)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { <-r.stop; cancel() }()
	if err := r.dispatcher.EnsureCursors(ctx); err != nil {
		return err
	}
	for ctx.Err() == nil {
		if err := r.listen(ctx); err != nil && ctx.Err() == nil {
			r.logger.WarnContext(ctx, "dispatcher: listener failed; reconnecting", "err", err)
			select {
			case <-ctx.Done():
			case <-time.After(r.poll):
			}
		}
	}
	return nil
}

func (r *DispatcherRunner) Stop(ctx context.Context) error {
	close(r.stop)
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *DispatcherRunner) listen(ctx context.Context) error {
	conn, err := pgx.ConnectConfig(ctx, r.pool.Config().ConnConfig.Copy())
	if err != nil {
		return err
	}
	// Closing ends the LISTEN; an error closing a connection we are done with changes nothing.
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	if _, err := conn.Exec(ctx, `LISTEN platform_events`); err != nil {
		return err
	}
	for ctx.Err() == nil {
		n, err := r.dispatcher.DispatchOnce(ctx)
		if err != nil && ctx.Err() == nil {
			r.logger.ErrorContext(ctx, "dispatcher: dispatch failed", "err", err)
		}
		if n > 0 {
			continue // there may be more behind this batch
		}
		waitCtx, cancel := context.WithTimeout(ctx, r.poll)
		_, err = conn.WaitForNotification(waitCtx)
		cancel()
		if err != nil && waitCtx.Err() == nil {
			return err // the listening connection failed
		}
		if err == nil {
			// Woken by a commit: others usually follow within milliseconds.
			// Gather them into one cycle instead of one per event; each
			// cycle costs a transaction per subscription.
			if err := r.gather(ctx, conn); err != nil {
				return err
			}
		}
	}
	return nil
}

// gather waits up to gatherWindow and consumes the notifications that
// arrive meanwhile.
func (r *DispatcherRunner) gather(ctx context.Context, conn *pgx.Conn) error {
	gctx, cancel := context.WithTimeout(ctx, gatherWindow)
	defer cancel()
	for {
		if _, err := conn.WaitForNotification(gctx); err != nil {
			if gctx.Err() != nil {
				return nil // the window ended
			}
			return err
		}
	}
}

// gatherWindow bounds what gathering adds to an event's delivery.
const gatherWindow = 10 * time.Millisecond
