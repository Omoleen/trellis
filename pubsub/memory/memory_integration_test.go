//go:build integration

package memory_test

import (
	"context"
	"log"
	"os"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/pubsub/memory"
	"github.com/omoleen/trellis/pubsub/pubsubtest"
	"github.com/omoleen/trellis/testkit"
)

var pg *testkit.Postgres

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	pg, err = testkit.StartPostgres(ctx, testkit.PostgresOptions{Image: "postgres:17", TemplateKey: "pubsub-v1", Migrate: roleOnly})
	if err != nil {
		log.Fatal(err)
	}
	code := m.Run()
	_ = pg.Terminate(ctx)
	os.Exit(code)
}

func roleOnly(ctx context.Context, ownerURL string) error {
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
}

func TestConformanceWithTransactions(t *testing.T) {
	// The memory broker is one process: every "replica" of a test shares it.
	var mu sync.Mutex
	envs := map[*testing.T]pubsubtest.Env{}
	pubsubtest.Run(t, func(t *testing.T) pubsubtest.Env {
		mu.Lock()
		defer mu.Unlock()
		if env, ok := envs[t]; ok {
			return env
		}
		pool, err := database.NewPool(context.Background(), pg.DB(t).AppURL, "pubsub-test", 4, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		b := memory.New()
		t.Cleanup(func() { _ = b.Close() })
		envs[t] = pubsubtest.Env{Broker: b, Tx: database.NewTxManager(pool, nil, "pubsub_rw", false)}
		return envs[t]
	})
}
