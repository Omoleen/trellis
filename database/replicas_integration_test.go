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
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/testkit"
)

// Replica tests run against a real streaming standby (testkit.Replicated),
// one pair for the package, started by the first test that needs it. They
// do not run in parallel: another test's writes would make the standby lag
// at the moment one test expects it caught up.

const unreachable = "postgres://app_rw:test@127.0.0.1:1/none?sslmode=disable&connect_timeout=1"

var (
	pairOnce   sync.Once
	sharedPair *testkit.Replicated
	pairErr    error
)

func pair(t *testing.T) *testkit.Replicated {
	t.Helper()
	pairOnce.Do(func() {
		sharedPair, pairErr = testkit.NewReplicated(context.Background(), "postgres:17", func(ctx context.Context, ownerURL string) error {
			conn, err := pgx.Connect(ctx, ownerURL)
			if err != nil {
				return err
			}
			defer func() { _ = conn.Close(ctx) }()
			_, err = conn.Exec(ctx, schema)
			return err
		})
	})
	if pairErr != nil {
		t.Fatal(pairErr)
	}
	return sharedPair
}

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
	pair     *testkit.Replicated
	billing  *database.TxManager
	replicas []*pgxpool.Pool
	tenant   uuid.UUID
	logs     *syncBuffer
}

// replicaSetup: billing writes to the pair's primary and reads from the
// replica set built from replicaURLs (default: the standby).
func replicaSetup(t *testing.T, maxLag time.Duration, replicaURLs ...string) replicaFixture {
	t.Helper()
	ctx := context.Background()
	r := pair(t)
	f := replicaFixture{pair: r, tenant: uuid.New(), logs: &syncBuffer{}}
	primary := newPool(t, r.Primary.AppURL)
	if len(replicaURLs) == 0 {
		replicaURLs = []string{r.Replica.AppURL}
	}
	for _, u := range replicaURLs {
		f.replicas = append(f.replicas, newPool(t, u))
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

// read reports which server served a read-only transaction and the notes
// it saw for the fixture's tenant.
func (f replicaFixture) read(ctx context.Context, t *testing.T) (side, notes string) {
	t.Helper()
	var standby bool
	var all []string
	err := f.billing.ReadTx(ctx, database.Tenant(f.tenant), func(ctx context.Context) error {
		c := f.billing.Conn(ctx)
		if err := c.QueryRow(ctx, `SELECT pg_is_in_recovery()`).Scan(&standby); err != nil {
			return err
		}
		rows, err := c.Query(ctx, `SELECT note FROM billing.invoices ORDER BY note`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var n string
			if err := rows.Scan(&n); err != nil {
				return err
			}
			all = append(all, n)
		}
		return rows.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
	side = "primary"
	if standby {
		side = "replica"
	}
	return side, strings.Join(all, ",")
}

func (f replicaFixture) write(ctx context.Context, t *testing.T, note string) {
	t.Helper()
	if err := f.billing.WithinTx(ctx, database.Tenant(f.tenant), func(ctx context.Context) error {
		return insertInvoice(ctx, f.billing, note)
	}); err != nil {
		t.Fatal(err)
	}
}

func eventuallyOn(t *testing.T, f replicaFixture, ctx context.Context, want string) {
	t.Helper()
	testkit.Eventually(t, 15*time.Second, func() (bool, error) { side, _ := f.read(ctx, t); return side == want, nil })
}

func TestReadsMoveToAReplicaOnceItIsChecked(t *testing.T) {
	f := replicaSetup(t, time.Hour)
	if side, _ := f.read(context.Background(), t); side != "primary" {
		t.Fatalf("read on %s before the first health check, want the primary", side)
	}
	eventuallyOn(t, f, context.Background(), "replica")
}

func TestAReplicaWithNoLagIsUsedAtZeroTolerance(t *testing.T) {
	f := replicaSetup(t, 0) // a standby that has replayed all it received has lag 0
	f.pair.WaitCaughtUp(t)
	eventuallyOn(t, f, context.Background(), "replica")
}

func TestAReplicaBeyondTheLagLimitIsExcluded(t *testing.T) {
	f := replicaSetup(t, -time.Second) // nothing is fresh enough
	testkit.Eventually(t, 15*time.Second, func() (bool, error) {
		return strings.Contains(f.logs.String(), "read replica excluded"), nil
	})
	if side, _ := f.read(context.Background(), t); side != "primary" {
		t.Fatalf("read served by the %s, want the primary", side)
	}
}

func TestAnUnreachableReplicaDoesNotHideTheNextOne(t *testing.T) {
	f := replicaSetup(t, time.Hour, unreachable, pair(t).Replica.AppURL)
	eventuallyOn(t, f, context.Background(), "replica")
	if !strings.Contains(f.logs.String(), `"replica":0`) {
		t.Fatalf("the unreachable replica's exclusion was not logged: %s", f.logs.String())
	}
}

func TestAReplicaThatFailsIsDroppedOnTheNextCheck(t *testing.T) {
	f := replicaSetup(t, time.Hour)
	eventuallyOn(t, f, context.Background(), "replica")
	f.replicas[0].Close() // the replica goes away
	eventuallyOn(t, f, context.Background(), "primary")
}

func TestPrimaryOverridesReplicas(t *testing.T) {
	f := replicaSetup(t, time.Hour)
	eventuallyOn(t, f, context.Background(), "replica")
	if side, _ := f.read(database.Primary(context.Background()), t); side != "primary" {
		t.Fatalf("database.Primary read served by the %s", side)
	}
}

func TestAnEmptyConsistencyTokenStillUsesReplicas(t *testing.T) {
	f := replicaSetup(t, time.Hour)
	ctx, c := database.WithConsistency(context.Background(), "")
	eventuallyOn(t, f, ctx, "replica")
	if c.Token() != "" {
		t.Fatalf("a read recorded a write position: %q", c.Token())
	}
}

func TestWritesNeverUseAReplica(t *testing.T) {
	f := replicaSetup(t, time.Hour)
	eventuallyOn(t, f, context.Background(), "replica")
	f.write(context.Background(), t, "write") // a write on a standby would fail: it is read-only
	if side, notes := f.read(database.Primary(context.Background()), t); side != "primary" || notes != "write" {
		t.Fatalf("after the write: %s saw %q", side, notes)
	}
}

// §11.7a, read replica lagging: the standby's replay is paused. A read with
// the caller's consistency token goes to the primary and sees the caller's
// write (read-your-writes); a read without one uses the standby and sees the
// past; a limit the lag exceeds excludes the standby; once it replays past
// the token, the caller's reads may use it again.
func TestReadYourWritesWhileTheReplicaLags(t *testing.T) {
	f := replicaSetup(t, time.Hour)
	strict := replicaSetup(t, time.Second)
	strict.tenant = f.tenant
	eventuallyOn(t, f, context.Background(), "replica")
	f.pair.PauseReplay(t)
	t.Cleanup(func() { f.pair.ResumeReplay(t) })

	session, c := database.WithConsistency(context.Background(), "")
	f.write(session, t, "mine")
	if c.Token() == "" {
		t.Fatal("no write position recorded after commit")
	}
	if side, notes := f.read(session, t); side != "primary" || notes != "mine" {
		t.Fatalf("read with the token: %s saw %q, want the primary and the caller's write", side, notes)
	}
	next, _ := database.WithConsistency(context.Background(), c.Token()) // the token as a client returns it
	if side, notes := f.read(next, t); side != "primary" || notes != "mine" {
		t.Fatalf("read with the returned token: %s saw %q", side, notes)
	}
	if side, notes := f.read(context.Background(), t); side != "replica" || notes != "" {
		t.Fatalf("read without a token: %s saw %q, want the paused standby, which has not replayed the write", side, notes)
	}
	testkit.Eventually(t, 30*time.Second, func() (bool, error) {
		strict.write(context.Background(), t, "more") // the primary moves on; the paused standby's delay grows
		side, _ := strict.read(context.Background(), t)
		return side == "primary", nil
	})

	f.pair.ResumeReplay(t)
	f.pair.WaitCaughtUp(t)
	eventuallyOn(t, f, session, "replica") // replayed past the token
	if _, notes := f.read(session, t); !strings.Contains(notes, "mine") {
		t.Fatalf("the caught-up standby does not show the caller's write: %q", notes)
	}
}
