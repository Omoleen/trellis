package testkit

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Replicated is a primary and a streaming hot standby of it, in their own
// containers (never the shared test server): what the read-replica rows of
// BASE §11.7a need. Replay can be paused to make the standby lag.
type Replicated struct {
	Primary, Replica Database // the "postgres" database on each server

	network          *testcontainers.DockerNetwork
	primary, replica *testcontainers.DockerContainer
}

// StartReplicated is NewReplicated for one test: it fails t on error and
// stops the pair when t ends.
func StartReplicated(t testing.TB, image string, migrate func(ctx context.Context, ownerURL string) error) *Replicated {
	t.Helper()
	r, err := NewReplicated(context.Background(), image, migrate)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Terminate(context.Background()) })
	return r
}

// NewReplicated starts the pair, runs migrate on the primary (as app_owner),
// gives app_rw a known password, and waits until the standby has replayed
// everything. Terminate stops it (TestMain, for a pair shared by a package).
func NewReplicated(ctx context.Context, image string, migrate func(ctx context.Context, ownerURL string) error) (r *Replicated, err error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	r = &Replicated{}
	defer func() {
		if err != nil {
			_ = r.Terminate(context.WithoutCancel(ctx))
		}
	}()
	if r.network, err = network.New(ctx); err != nil {
		return r, err
	}
	env := map[string]string{"POSTGRES_USER": "app_owner", "POSTGRES_PASSWORD": "test", "POSTGRES_DB": "postgres"}
	r.primary, err = testcontainers.Run(ctx, image,
		network.WithNetwork([]string{"primary"}, r.network),
		testcontainers.WithEnv(env),
		testcontainers.WithExposedPorts("5432/tcp"),
		testcontainers.WithFiles(testcontainers.ContainerFile{
			ContainerFilePath: "/docker-entrypoint-initdb.d/replication.sh", FileMode: 0o755,
			Reader: strings.NewReader(`echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"` + "\n"),
		}),
		testcontainers.WithCmd("postgres", "-c", "wal_level=replica", "-c", "max_wal_senders=5", "-c", "hot_standby=on"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(2*time.Minute)),
	)
	if err != nil {
		return r, err
	}
	if r.Primary.OwnerURL, err = endpointURL(ctx, r.primary, "app_owner"); err != nil {
		return r, err
	}
	if err := migrate(ctx, r.Primary.OwnerURL); err != nil {
		return r, fmt.Errorf("migrate the primary: %w", err)
	}
	conn, err := pgx.Connect(ctx, r.Primary.OwnerURL)
	if err != nil {
		return r, err
	}
	_, err = conn.Exec(ctx, "ALTER ROLE app_rw LOGIN PASSWORD 'test'")
	_ = conn.Close(context.WithoutCancel(ctx))
	if err != nil {
		return r, err
	}
	r.replica, err = testcontainers.Run(ctx, image,
		network.WithNetwork([]string{"replica"}, r.network),
		testcontainers.WithEnv(map[string]string{"PGPASSWORD": "test"}),
		testcontainers.WithExposedPorts("5432/tcp"),
		testcontainers.WithEntrypoint("bash", "-c", `set -e
D=/var/lib/postgresql/data
until pg_basebackup -h primary -U app_owner -D "$D" -R -X stream -c fast; do rm -rf "$D"/*; sleep 1; done
chown -R postgres:postgres "$D"; chmod 700 "$D"
exec gosu postgres postgres -c hot_standby=on`),
		testcontainers.WithWaitStrategy(wait.ForLog("ready to accept read-only connections").WithStartupTimeout(2*time.Minute)),
	)
	if err != nil {
		return r, err
	}
	for _, u := range []struct {
		dst  *string
		c    *testcontainers.DockerContainer
		user string
	}{{&r.Primary.AppURL, r.primary, "app_rw"}, {&r.Replica.OwnerURL, r.replica, "app_owner"}, {&r.Replica.AppURL, r.replica, "app_rw"}} {
		if *u.dst, err = endpointURL(ctx, u.c, u.user); err != nil {
			return r, err
		}
	}
	return r, r.waitCaughtUp(ctx)
}

// Terminate stops both servers and removes their network.
func (r *Replicated) Terminate(ctx context.Context) error {
	var errs []error
	for _, c := range []*testcontainers.DockerContainer{r.replica, r.primary} {
		if c != nil {
			errs = append(errs, c.Terminate(ctx))
		}
	}
	if r.network != nil {
		errs = append(errs, r.network.Remove(ctx))
	}
	return errors.Join(errs...)
}

func endpointURL(ctx context.Context, c *testcontainers.DockerContainer, user string) (string, error) {
	hostPort, err := c.PortEndpoint(ctx, "5432/tcp", "")
	if err != nil {
		return "", err
	}
	u := url.URL{Scheme: "postgres", User: url.UserPassword(user, "test"), Host: hostPort, Path: "/postgres", RawQuery: "sslmode=disable"}
	return u.String(), nil
}

// PauseReplay stops the standby applying WAL: it still serves reads, of
// data that ages from now on.
func (r *Replicated) PauseReplay(t testing.TB) { r.exec(t, "SELECT pg_wal_replay_pause()") }

// ResumeReplay lets the standby catch up.
func (r *Replicated) ResumeReplay(t testing.TB) { r.exec(t, "SELECT pg_wal_replay_resume()") }

// WaitCaughtUp waits until the standby has replayed everything the primary
// has written so far.
func (r *Replicated) WaitCaughtUp(t testing.TB) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := r.waitCaughtUp(ctx); err != nil {
		t.Fatal(err)
	}
}

func (r *Replicated) waitCaughtUp(ctx context.Context) error {
	p, err := pgx.Connect(ctx, r.Primary.OwnerURL)
	if err != nil {
		return err
	}
	defer func() { _ = p.Close(context.WithoutCancel(ctx)) }()
	var lsn string
	if err := p.QueryRow(ctx, "SELECT pg_current_wal_lsn()::text").Scan(&lsn); err != nil {
		return err
	}
	for {
		var caught bool
		if err := r.query(ctx, "SELECT pg_last_wal_replay_lsn() >= $1::pg_lsn", &caught, lsn); err != nil {
			return err
		}
		if caught {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("the standby did not catch up: %w", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (r *Replicated) exec(t testing.TB, sql string) {
	t.Helper()
	var ignored any
	if err := r.query(context.Background(), sql, &ignored); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func (r *Replicated) query(ctx context.Context, sql string, dst any, args ...any) error {
	c, err := pgx.Connect(ctx, r.Replica.OwnerURL)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close(context.WithoutCancel(ctx)) }()
	if err := c.QueryRow(ctx, sql, args...).Scan(dst); err != nil {
		return fmt.Errorf("on the replica: %w", err)
	}
	return nil
}
