//go:build integration

package cache_test

import (
	"context"
	"errors"
	"log"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/omoleen/trellis/cache"
	"github.com/omoleen/trellis/database"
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

func txManager(t *testing.T) *database.TxManager {
	t.Helper()
	pool, err := database.NewPool(context.Background(), pg.DB(t).AppURL, "cache-test", 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return database.NewTxManager(pool, nil, "pubsub_rw", false)
}

func TestInvalidationWaitsForCommitAndRepeatsAfterTheRaceWindow(t *testing.T) {
	old := cache.RaceDelay
	cache.RaceDelay = 200 * time.Millisecond
	t.Cleanup(func() { cache.RaceDelay = old })
	tx := txManager(t)
	s := newStore(t)
	ctx := context.Background()
	_ = s.Set(ctx, "k", []byte("old"), time.Minute)
	errRollback := errors.New("roll back")
	_ = tx.WithinTx(ctx, database.Tenant(uuid.New()), func(ctx context.Context) error {
		if err := cache.Invalidate(ctx, s, "k"); err != nil {
			t.Fatal(err)
		}
		return errRollback
	})
	if _, ok, _ := s.Get(ctx, "k"); !ok {
		t.Fatal("a rolled-back transaction invalidated the key")
	}
	err := tx.WithinTx(ctx, database.Tenant(uuid.New()), func(ctx context.Context) error {
		if err := cache.Invalidate(ctx, s, "k"); err != nil {
			return err
		}
		if _, ok, _ := s.Get(ctx, "k"); !ok {
			t.Error("invalidated before commit")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := s.Get(ctx, "k"); ok {
		t.Fatal("not invalidated after commit")
	}
	// A reader that loaded the old row before the commit sets it just after.
	_ = s.Set(ctx, "k", []byte("old, read before the commit"), time.Minute)
	testkit.Eventually(t, 5*time.Second, func() (bool, error) { _, ok, _ := s.Get(ctx, "k"); return !ok, nil })
}

func TestGetOrLoadRefusesInsideATransaction(t *testing.T) {
	t.Parallel()
	tx := txManager(t)
	l := cache.NewLoader(newStore(t))
	err := tx.ReadTx(context.Background(), database.Tenant(uuid.New()), func(ctx context.Context) error {
		_, err := cache.GetOrLoad(ctx, l, "k", time.Minute, func(context.Context) (int, error) { return 1, nil })
		return err
	})
	if !errors.Is(err, cache.ErrInTx) {
		t.Fatalf("got %v, want ErrInTx", err)
	}
}
