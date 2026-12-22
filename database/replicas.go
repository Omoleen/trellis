package database

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ReplicaSet tracks which read replicas are healthy and caught up.
type ReplicaSet struct {
	pools   []*pgxpool.Pool
	maxLag  time.Duration
	logger  *slog.Logger
	healthy atomic.Pointer[[]*pgxpool.Pool]
	next    atomic.Uint64
}

func NewReplicaSet(pools []*pgxpool.Pool, maxLag time.Duration, logger *slog.Logger) *ReplicaSet {
	rs := &ReplicaSet{pools: pools, maxLag: maxLag, logger: logger}
	none := []*pgxpool.Pool{}
	rs.healthy.Store(&none) // no replica is used until it has been checked
	return rs
}

// Run checks replica health every 2s until ctx ends.
func (rs *ReplicaSet) Run(ctx context.Context) {
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		rs.refresh(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (rs *ReplicaSet) refresh(ctx context.Context) {
	ok := make([]*pgxpool.Pool, 0, len(rs.pools))
	for i, p := range rs.pools {
		cctx, cancel := context.WithTimeout(ctx, time.Second)
		var lagSeconds *float64
		// A replica that has replayed everything it received is caught up even
		// if the primary has been idle; otherwise measure replay delay. With
		// WAL waiting and no transaction replayed since the standby started,
		// the delay is unknown (NULL): the replica is not used, never taken
		// as caught up.
		err := p.QueryRow(cctx, `
			SELECT CASE WHEN pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn() THEN 0
			            ELSE EXTRACT(EPOCH FROM now() - pg_last_xact_replay_timestamp()) END`).Scan(&lagSeconds)
		cancel()
		if err != nil || lagSeconds == nil {
			rs.logger.WarnContext(ctx, "read replica excluded", "replica", i, "lag", "unknown", "err", err)
			continue
		}
		if lag := time.Duration(*lagSeconds * float64(time.Second)); lag > rs.maxLag {
			rs.logger.WarnContext(ctx, "read replica excluded", "replica", i, "lag", lag)
			continue
		}
		ok = append(ok, p)
	}
	rs.healthy.Store(&ok)
}

func (rs *ReplicaSet) pick() *pgxpool.Pool {
	h := *rs.healthy.Load()
	if len(h) == 0 {
		return nil
	}
	return h[rs.next.Add(1)%uint64(len(h))]
}

// Consistency carries the caller's last write position across requests.
type Consistency struct {
	mu      sync.Mutex
	lsn     string
	primary bool // the write position is unknown: read from the primary
}

type consistencyKey struct{}
type primaryKey struct{}

// WithConsistency attaches the token the client sent (may be empty). The
// transport returns Token() to the client after the handler runs.
func WithConsistency(ctx context.Context, token string) (context.Context, *Consistency) {
	c := &Consistency{lsn: token}
	return context.WithValue(ctx, consistencyKey{}, c), c
}

func (c *Consistency) Token() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lsn
}

// Primary forces read-only transactions in ctx onto the primary.
func Primary(ctx context.Context) context.Context {
	return context.WithValue(ctx, primaryKey{}, true)
}

func primaryOnly(ctx context.Context) bool {
	if forced, _ := ctx.Value(primaryKey{}).(bool); forced {
		return true
	}
	c, _ := ctx.Value(consistencyKey{}).(*Consistency)
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.primary
}

var errReplicaBehind = errors.New("database: replica has not replayed the caller's last write")

// errReplicaDown: a replica failed between health checks; the read retries on the primary.
var errReplicaDown = errors.New("database: read replica unavailable")

// checkReplayed fails with errReplicaBehind when the replica is behind the
// caller's consistency token (or the token is unusable).
func checkReplayed(ctx context.Context, tx pgx.Tx) error {
	c, _ := ctx.Value(consistencyKey{}).(*Consistency)
	if c == nil {
		return nil
	}
	token := c.Token()
	if token == "" {
		return nil
	}
	var caughtUp bool
	if err := tx.QueryRow(ctx, `SELECT pg_last_wal_replay_lsn() >= $1::pg_lsn`, token).Scan(&caughtUp); err != nil || !caughtUp {
		return errReplicaBehind
	}
	return nil
}

// recordWritePosition stores the primary's WAL position after a commit, so
// later reads by the same caller only use replicas that have replayed it.
func recordWritePosition(ctx context.Context, primary *pgxpool.Pool) {
	c, _ := ctx.Value(consistencyKey{}).(*Consistency)
	if c == nil {
		return
	}
	var lsn string
	err := primary.QueryRow(ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&lsn)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil {
		c.primary = true // position unknown: stay on the primary for this request
		return
	}
	c.lsn = lsn
}
