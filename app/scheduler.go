package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/jobs"
)

// schedulerLock is the advisory lock that elects the one scheduling replica.
const schedulerLock = "trellis.scheduler"

// SchedulerRunner enqueues periodic jobs (§7.6). One replica leads: it holds a
// session advisory lock on a dedicated connection. If it dies, the lock goes
// with its connection and a standby takes over. At each window start it
// enqueues the job with DedupKey name:window, so a leader change that
// enqueues a window twice runs it once. Missed windows are not caught up.
type SchedulerRunner struct {
	pool     *pgxpool.Pool
	platform *database.TxManager
	queue    *jobs.Queue
	periodic []jobs.Periodic
	logger   *slog.Logger
	tick     time.Duration // how often the leader checks for a new window
	standby  time.Duration // how often a standby retries the lock
	stop     chan struct{}
	done     chan struct{}
}

func NewSchedulerRunner(pool *pgxpool.Pool, platform *database.TxManager, queue *jobs.Queue, periodic []jobs.Periodic, logger *slog.Logger) *SchedulerRunner {
	seen := map[string]bool{}
	for _, p := range periodic {
		if p.Name == "" || p.Every <= 0 || p.Args == nil || seen[p.Name] {
			panic(fmt.Sprintf("app: invalid or duplicate periodic job %q", p.Name))
		}
		seen[p.Name] = true
	}
	return &SchedulerRunner{pool: pool, platform: platform, queue: queue, periodic: periodic, logger: logger,
		tick: time.Second, standby: 5 * time.Second, stop: make(chan struct{}), done: make(chan struct{})}
}

func (r *SchedulerRunner) Name() string { return "scheduler" }

func (r *SchedulerRunner) Start() error {
	defer close(r.done)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { <-r.stop; cancel() }()
	for ctx.Err() == nil {
		if err := r.lead(ctx); err != nil && ctx.Err() == nil {
			r.logger.WarnContext(ctx, "scheduler: lost or could not take leadership", "err", err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(r.standby):
		}
	}
	return nil
}

func (r *SchedulerRunner) Stop(ctx context.Context) error {
	close(r.stop)
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// lead holds the lock and schedules until ctx ends or the connection fails.
// It returns nil without scheduling when another replica leads.
func (r *SchedulerRunner) lead(ctx context.Context) error {
	conn, err := pgx.ConnectConfig(ctx, r.pool.Config().ConnConfig.Copy())
	if err != nil {
		return err
	}
	// Closing the connection releases the lock, whatever state it is in.
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	var leader bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtext($1))`, schedulerLock).Scan(&leader); err != nil || !leader {
		return err
	}
	r.logger.InfoContext(ctx, "scheduler: leading")
	last := map[string]time.Time{}
	for {
		// Database time (R4); the query also checks the lock's connection.
		var now time.Time
		if err := conn.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
			return err
		}
		for _, p := range r.periodic {
			window := now.Truncate(p.Every)
			if last[p.Name].Equal(window) {
				continue
			}
			if err := r.enqueue(ctx, p, window); err != nil {
				r.logger.ErrorContext(ctx, "scheduler: enqueue failed; retrying next tick", "job", p.Name, "err", err)
				continue
			}
			last[p.Name] = window
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(r.tick):
		}
	}
}

func (r *SchedulerRunner) enqueue(ctx context.Context, p jobs.Periodic, window time.Time) error {
	by := auth.System("scheduler", uuid.Nil, uuid.Nil)
	err := r.platform.WithinTx(ctx, database.Platform(), func(ctx context.Context) error {
		return jobs.Enqueue(ctx, r.queue, by, p.Args(window), jobs.EnqueueOptions{
			DedupKey: p.Name + ":" + window.UTC().Format(time.RFC3339),
		})
	})
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
