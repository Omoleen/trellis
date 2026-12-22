// Package instances is the registry of live replicas (§10.8): every process
// heartbeats a row, so the application knows how many replicas run without
// being told, and checks its connection budget against them.
package instances

import (
	"context"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/omoleen/trellis/database"
)

// Role shares of DB_CONN_BUDGET (§10.8).
var shares = map[string]float64{"api": 0.6, "worker": 0.4}

// DefaultMaxConns is a role's pool size from the connection budget:
// budget × role share ÷ the role's maximum replicas, at least 2.
func DefaultMaxConns(budget int, role string, replicasMax int) int32 {
	if budget <= 0 || replicasMax <= 0 {
		return 20
	}
	return int32(max(2, math.Floor(float64(budget)*shares[role]/float64(replicasMax))))
}

type Options struct {
	ID, Role, Version string
	Every             time.Duration    // heartbeat; default 10s. Rows older than 3× are not live.
	Budget            int              // DB_CONN_BUDGET; 0 disables the check
	MaxConns          map[string]int32 // each role's pool size, for the budget check
}

// Registry heartbeats this process and counts live replicas. It is a runner
// (Name, Start, Stop) in the intake phase of both binaries.
type Registry struct {
	platform *database.TxManager // platform_rw
	opts     Options
	logger   *slog.Logger
	mu       sync.Mutex
	live     map[string]int
	stop     chan struct{}
	done     chan struct{}
}

func New(platform *database.TxManager, opts Options, logger *slog.Logger) *Registry {
	if opts.Every <= 0 {
		opts.Every = 10 * time.Second
	}
	return &Registry{platform: platform, opts: opts, logger: logger,
		live: map[string]int{opts.Role: 1}, stop: make(chan struct{}), done: make(chan struct{})}
}

// Live is the number of live replicas of role, as of the last heartbeat.
// This process counts itself from the start, so it is never 0 for its own role.
func (r *Registry) Live(role string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := r.live[role]
	if role == r.opts.Role {
		n = max(n, 1)
	}
	return n
}

func (r *Registry) Name() string { return "instances" }

func (r *Registry) Start() error {
	defer close(r.done)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { <-r.stop; cancel() }()
	for {
		if err := r.beat(ctx); err != nil && ctx.Err() == nil {
			// Keep the last counts: a database blip must not change limits.
			r.logger.WarnContext(ctx, "instances: heartbeat failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(r.opts.Every):
		}
	}
}

// Stop removes this process's row, so replicas see it gone at once.
func (r *Registry) Stop(ctx context.Context) error {
	close(r.stop)
	select {
	case <-r.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	return r.platform.WithinTx(ctx, database.Platform(), func(ctx context.Context) error {
		_, err := r.platform.Conn(ctx).Exec(ctx, `DELETE FROM platform.instances WHERE id = $1`, r.opts.ID)
		return err
	})
}

func (r *Registry) beat(ctx context.Context) error {
	live := map[string]int{}
	err := r.platform.WithinTx(ctx, database.Platform(), func(ctx context.Context) error {
		conn := r.platform.Conn(ctx)
		if _, err := conn.Exec(ctx, `
			INSERT INTO platform.instances (id, role, version) VALUES ($1, $2, $3)
			ON CONFLICT (id) DO UPDATE SET role = $2, version = $3, heartbeat_at = now()`,
			r.opts.ID, r.opts.Role, r.opts.Version); err != nil {
			return err
		}
		rows, err := conn.Query(ctx, `
			SELECT role, count(*) FROM platform.instances
			WHERE heartbeat_at > now() - make_interval(secs => $1) GROUP BY role`, 3*r.opts.Every.Seconds())
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var role string
			var n int
			if err := rows.Scan(&role, &n); err != nil {
				return err
			}
			live[role] = n
		}
		return rows.Err()
	})
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.live = live
	r.mu.Unlock()
	r.checkBudget(ctx, live)
	return nil
}

// checkBudget warns when the live replicas' pools could exceed the budget
// (C4): a replica bound raised without the budget, or a leaked instance.
func (r *Registry) checkBudget(ctx context.Context, live map[string]int) {
	if r.opts.Budget <= 0 {
		return
	}
	total := 0
	for role, n := range live {
		total += n * int(r.opts.MaxConns[role])
	}
	if total > r.opts.Budget {
		r.logger.WarnContext(ctx, "instances: live replicas can open more connections than the budget",
			"connections", total, "budget", r.opts.Budget)
	}
}
