//go:build integration

package database_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/testkit"
)

// The "replica" is a second database cloned from the same template, not a
// streaming replica: each side holds a different marker row for the test's
// tenant, so a read shows where it ran. Replication lag and replay are
// covered by the fault-injection suite against a real standby.

const unreachable = "postgres://app_rw:test@127.0.0.1:1/none?sslmode=disable&connect_timeout=1"

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}
func (s *syncBuffer) String() string { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

type replicaFixture struct {
	billing  *database.TxManager
	replicas []*pgxpool.Pool
	tenant   uuid.UUID
	logs     *syncBuffer
}

func replicaSetup(t *testing.T, maxLag time.Duration, replicaURLs ...string) replicaFixture {
	t.Helper()
	ctx := context.Background()
	f := replicaFixture{tenant: uuid.New(), logs: &syncBuffer{}}
	primary := newPool(t, pg.DB(t).AppURL)
	seed(t, primary, f.tenant, "on primary")
	if len(replicaURLs) == 0 {
		replicaURLs = []string{pg.DB(t).AppURL}
	}
	for _, u := range replicaURLs {
		p := newPool(t, u)
		if u != unreachable {
			seed(t, p, f.tenant, "on replica")
		}
		f.replicas = append(f.replicas, p)
	}
	set := database.NewReplicaSet(f.replicas, maxLag, slog.New(slog.NewJSONHandler(f.logs, nil)))
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { set.Run(runCtx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	f.billing = database.NewTxManager(primary, set, "billing_rw", false)
	return f
}

func newPool(t *testing.T, url string) *pgxpool.Pool {
	t.Helper()
	p, err := database.NewPool(context.Background(), url, "replica-test", 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func seed(t *testing.T, pool *pgxpool.Pool, tenant uuid.UUID, note string) {
	t.Helper()
	m := database.NewTxManager(pool, nil, "billing_rw", false)
	if err := m.WithinTx(context.Background(), database.Tenant(tenant), func(ctx context.Context) error {
		return insertInvoice(ctx, m, note)
	}); err != nil {
		t.Fatal(err)
	}
}

// where reports which side served a read-only transaction.
func (f replicaFixture) where(ctx context.Context, t *testing.T) string {
	t.Helper()
	var notes []string
	err := f.billing.ReadTx(ctx, database.Tenant(f.tenant), func(ctx context.Context) error {
		rows, err := f.billing.Conn(ctx).Query(ctx, `SELECT note FROM billing.invoices ORDER BY note`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var n string
			if err := rows.Scan(&n); err != nil {
				return err
			}
			notes = append(notes, n)
		}
		return rows.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
	return strings.Join(notes, ",")
}

func eventuallyOn(t *testing.T, f replicaFixture, ctx context.Context, want string) {
	t.Helper()
	testkit.Eventually(t, 10*time.Second, func() (bool, error) { return f.where(ctx, t) == want, nil })
}

func TestReadsMoveToAReplicaOnceItIsChecked(t *testing.T) {
	t.Parallel()
	f := replicaSetup(t, time.Hour)
	eventuallyOn(t, f, context.Background(), "on replica")
}

func TestAReplicaWithNoLagIsUsedAtZeroTolerance(t *testing.T) {
	t.Parallel()
	f := replicaSetup(t, 0) // lag 0 is not more than 0
	eventuallyOn(t, f, context.Background(), "on replica")
}

func TestAReplicaBeyondTheLagLimitIsExcluded(t *testing.T) {
	t.Parallel()
	f := replicaSetup(t, -time.Second) // nothing is fresh enough
	testkit.Eventually(t, 10*time.Second, func() (bool, error) {
		return strings.Contains(f.logs.String(), "read replica excluded"), nil
	})
	if got := f.where(context.Background(), t); got != "on primary" {
		t.Fatalf("read served by %q, want the primary", got)
	}
}

func TestAnUnreachableReplicaDoesNotHideTheNextOne(t *testing.T) {
	t.Parallel()
	f := replicaSetup(t, time.Hour, unreachable, pg.DB(t).AppURL)
	eventuallyOn(t, f, context.Background(), "on replica")
	if !strings.Contains(f.logs.String(), `"replica":0`) {
		t.Fatalf("the unreachable replica's exclusion was not logged: %s", f.logs.String())
	}
}

func TestAReplicaThatFailsIsDroppedOnTheNextCheck(t *testing.T) {
	t.Parallel()
	f := replicaSetup(t, time.Hour)
	eventuallyOn(t, f, context.Background(), "on replica")
	f.replicas[0].Close() // the replica goes away
	eventuallyOn(t, f, context.Background(), "on primary")
}

func TestPrimaryOverridesReplicas(t *testing.T) {
	t.Parallel()
	f := replicaSetup(t, time.Hour)
	eventuallyOn(t, f, context.Background(), "on replica")
	if got := f.where(database.Primary(context.Background()), t); got != "on primary" {
		t.Fatalf("database.Primary read served by %q", got)
	}
}

func TestAnEmptyConsistencyTokenStillUsesReplicas(t *testing.T) {
	t.Parallel()
	f := replicaSetup(t, time.Hour)
	ctx, c := database.WithConsistency(context.Background(), "")
	eventuallyOn(t, f, ctx, "on replica")
	if c.Token() != "" {
		t.Fatalf("a read recorded a write position: %q", c.Token())
	}
}

func TestReadAfterWriteUsesThePrimary(t *testing.T) {
	t.Parallel()
	f := replicaSetup(t, time.Hour)
	ctx, c := database.WithConsistency(context.Background(), "")
	eventuallyOn(t, f, ctx, "on replica")
	if err := f.billing.WithinTx(ctx, database.Tenant(f.tenant), func(ctx context.Context) error {
		return insertInvoice(ctx, f.billing, "my write")
	}); err != nil {
		t.Fatal(err)
	}
	if c.Token() == "" {
		t.Fatal("no write position recorded after commit")
	}
	// The stand-in replica cannot show it replayed that position, so the
	// caller's next reads go to the primary and include its own write.
	if got := f.where(ctx, t); got != "my write,on primary" {
		t.Fatalf("read-your-writes: served %q", got)
	}
	next, _ := database.WithConsistency(context.Background(), c.Token())
	if got := f.where(next, t); got != "my write,on primary" {
		t.Fatalf("token returned by the client: served %q", got)
	}
}

func TestWritesNeverUseAReplica(t *testing.T) {
	t.Parallel()
	f := replicaSetup(t, time.Hour)
	eventuallyOn(t, f, context.Background(), "on replica")
	if err := f.billing.WithinTx(context.Background(), database.Tenant(f.tenant), func(ctx context.Context) error {
		return insertInvoice(ctx, f.billing, "write")
	}); err != nil {
		t.Fatal(err)
	}
	if got := f.where(database.Primary(context.Background()), t); got != "on primary,write" {
		t.Fatalf("the write did not reach the primary: %q", got)
	}
}
