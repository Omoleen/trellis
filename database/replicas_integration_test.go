//go:build integration

package database_test

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/testkit"
)

// replicaSetup gives billing a primary and a "replica": a second database
// cloned from the same template. It is not a streaming replica, so it never
// has the primary's writes, which lets each test tell where a read went.
// Real replication lag is covered by the fault-injection suite.
type replicaFixture struct {
	primary *pgxpool.Pool
	billing *database.TxManager
	set     *database.ReplicaSet
}

func replicaSetup(t *testing.T, replicaURLs ...string) replicaFixture {
	t.Helper()
	ctx := context.Background()
	primary, err := database.NewPool(ctx, pg.DB(t).AppURL, "primary", 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(primary.Close)
	if len(replicaURLs) == 0 {
		replicaURLs = []string{pg.DB(t).AppURL}
	}
	var pools []*pgxpool.Pool
	for _, u := range replicaURLs {
		p, err := database.NewPool(ctx, u, "replica", 4, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(p.Close)
		pools = append(pools, p)
	}
	set := database.NewReplicaSet(pools, time.Hour, slog.New(slog.NewTextHandler(io.Discard, nil)))
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { set.Run(runCtx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return replicaFixture{primary: primary, billing: database.NewTxManager(primary, set, "billing_rw", false), set: set}
}

func (f replicaFixture) seedPrimary(t *testing.T, tenant uuid.UUID) {
	t.Helper()
	m := database.NewTxManager(f.primary, nil, "billing_rw", false)
	if err := m.WithinTx(context.Background(), database.Tenant(tenant), func(ctx context.Context) error {
		return insertInvoice(ctx, m, "on primary")
	}); err != nil {
		t.Fatal(err)
	}
}

func (f replicaFixture) count(ctx context.Context, t *testing.T, tenant uuid.UUID) int {
	t.Helper()
	return countInvoices(ctx, t, f.billing, tenant)
}

func TestReadsGoToAHealthyReplica(t *testing.T) {
	t.Parallel()
	f := replicaSetup(t)
	tenant := uuid.New()
	f.seedPrimary(t, tenant)
	ctx := context.Background()
	// Before the first health check no replica is trusted: reads use the primary.
	// After it, reads move to the replica, which lacks the primary's row.
	testkit.Eventually(t, 5*time.Second, func() (bool, error) {
		return f.count(ctx, t, tenant) == 0, nil
	})
}

func TestPrimaryOverridesReplicas(t *testing.T) {
	t.Parallel()
	f := replicaSetup(t)
	tenant := uuid.New()
	f.seedPrimary(t, tenant)
	ctx := context.Background()
	testkit.Eventually(t, 5*time.Second, func() (bool, error) { return f.count(ctx, t, tenant) == 0, nil })
	if got := f.count(database.Primary(ctx), t, tenant); got != 1 {
		t.Fatalf("database.Primary read saw %d rows, want 1 (the primary's)", got)
	}
}

func TestReadAfterWriteUsesPrimaryUntilReplicaCatchesUp(t *testing.T) {
	t.Parallel()
	f := replicaSetup(t)
	tenant := uuid.New()
	ctx := context.Background()
	testkit.Eventually(t, 5*time.Second, func() (bool, error) { return f.count(ctx, t, tenant) == 0, nil })

	reqCtx, c := database.WithConsistency(ctx, "")
	if err := f.billing.WithinTx(reqCtx, database.Tenant(tenant), func(ctx context.Context) error {
		return insertInvoice(ctx, f.billing, "my write")
	}); err != nil {
		t.Fatal(err)
	}
	if c.Token() == "" {
		t.Fatal("no write position recorded after commit")
	}
	// The replica cannot show it has replayed that position, so the read
	// falls back to the primary and the caller sees its own write.
	if got := f.count(reqCtx, t, tenant); got != 1 {
		t.Fatalf("read-your-writes: saw %d rows, want 1", got)
	}
	// A later request carrying the token back gets the same guarantee.
	nextCtx, _ := database.WithConsistency(ctx, c.Token())
	if got := f.count(nextCtx, t, tenant); got != 1 {
		t.Fatalf("token from the client: saw %d rows, want 1", got)
	}
}

func TestUnreachableReplicaIsExcluded(t *testing.T) {
	t.Parallel()
	f := replicaSetup(t, "postgres://app_rw:test@127.0.0.1:1/none?sslmode=disable&connect_timeout=1")
	tenant := uuid.New()
	f.seedPrimary(t, tenant)
	ctx := context.Background()
	for range 5 {
		if got := f.count(ctx, t, tenant); got != 1 {
			t.Fatalf("read saw %d rows, want 1 (primary; the replica is down)", got)
		}
	}
}

func TestWritesNeverUseAReplica(t *testing.T) {
	t.Parallel()
	f := replicaSetup(t)
	tenant := uuid.New()
	ctx := context.Background()
	testkit.Eventually(t, 5*time.Second, func() (bool, error) { return f.count(ctx, t, tenant) == 0, nil })
	if err := f.billing.WithinTx(ctx, database.Tenant(tenant), func(ctx context.Context) error {
		return insertInvoice(ctx, f.billing, "write")
	}); err != nil {
		t.Fatal(err)
	}
	if got := f.count(database.Primary(ctx), t, tenant); got != 1 {
		t.Fatalf("the write did not reach the primary: %d rows", got)
	}
}
