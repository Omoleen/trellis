//go:build integration

package postgres_test

import (
	"context"
	"log"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/pubsub/postgres"
	"github.com/omoleen/trellis/pubsub/pubsubtest"
	"github.com/omoleen/trellis/testkit"
)

var pg *testkit.Postgres

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	pg, err = testkit.StartPostgres(ctx, testkit.PostgresOptions{Image: "postgres:17", TemplateKey: "pubsub-v1", Migrate: func(ctx context.Context, ownerURL string) error {
		conn, err := pgx.Connect(ctx, ownerURL)
		if err != nil {
			return err
		}
		defer conn.Close(ctx)
		_, err = conn.Exec(ctx, `DO $$ BEGIN
			IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'app_rw') THEN CREATE ROLE app_rw LOGIN NOINHERIT; END IF;
			IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pubsub_rw') THEN CREATE ROLE pubsub_rw NOLOGIN; END IF;
		END $$; GRANT pubsub_rw TO app_rw;`)
		return err
	}})
	if err != nil {
		log.Fatal(err)
	}
	code := m.Run()
	_ = pg.Terminate(ctx)
	os.Exit(code)
}

// world is one test's database; each broker on it is one replica.
type world struct {
	mu    sync.Mutex
	pools map[*testing.T]*pgxpool.Pool
}

func (w *world) pool(t *testing.T) *pgxpool.Pool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if p, ok := w.pools[t]; ok {
		return p
	}
	p, err := database.NewPool(context.Background(), pg.DB(t).AppURL, "pubsub-test", 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	w.pools[t] = p
	return p
}

func broker(t *testing.T, p *pgxpool.Pool) *postgres.Broker {
	t.Helper()
	b := postgres.New(t.Context(), p, slog.New(slog.DiscardHandler))
	t.Cleanup(func() { _ = b.Close() })
	select {
	case <-b.Ready():
	case <-time.After(10 * time.Second):
		t.Fatal("listener did not start")
	}
	return b
}

func TestConformance(t *testing.T) {
	w := &world{pools: map[*testing.T]*pgxpool.Pool{}}
	pubsubtest.Run(t, func(t *testing.T) pubsubtest.Env {
		p := w.pool(t)
		return pubsubtest.Env{Broker: broker(t, p), Tx: database.NewTxManager(p, nil, "pubsub_rw", false)}
	})
}

func TestTheListenerReconnectsAfterItsConnectionIsKilled(t *testing.T) {
	t.Parallel()
	w := &world{pools: map[*testing.T]*pgxpool.Pool{}}
	p := w.pool(t)
	b := broker(t, p)
	ch, done := b.Subscribe("platform.reconnect")
	defer done()
	owner, err := pgx.Connect(context.Background(), pg.DB(t).OwnerURL)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close(context.Background())
	// Kill every listening backend on this database (a failover, a network blip).
	if _, err := owner.Exec(context.Background(), `
		SELECT pg_terminate_backend(pid) FROM pg_stat_activity
		WHERE datname = current_database() AND query LIKE 'LISTEN%'`); err != nil {
		t.Fatal(err)
	}
	// Messages sent while it reconnects are lost (hints); keep sending until one arrives.
	testkit.Eventually(t, 15*time.Second, func() (bool, error) {
		if err := b.Publish(context.Background(), "platform.reconnect", []byte("ping")); err != nil {
			return false, err
		}
		select {
		case m := <-ch:
			return string(m.Payload) == "ping", nil
		case <-time.After(200 * time.Millisecond):
			return false, nil
		}
	})
}
