//go:build integration

package database_test

import (
	"context"
	"errors"
	"net/url"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/testkit"
)

// viaProxy is billing's TxManager reaching Postgres through a fault proxy,
// and one reaching it directly, to look at what really committed.
func viaProxy(t *testing.T, connectTimeout string) (*testkit.Proxy, *database.TxManager, *database.TxManager) {
	t.Helper()
	db := pg.DB(t)
	u, err := url.Parse(db.AppURL)
	if err != nil {
		t.Fatal(err)
	}
	proxy := testkit.NewProxy(t, u.Host)
	proxied := proxy.Via(t, db.AppURL)
	if connectTimeout != "" {
		pu, _ := url.Parse(proxied)
		q := pu.Query()
		q.Set("connect_timeout", connectTimeout)
		pu.RawQuery = q.Encode()
		proxied = pu.String()
	}
	pool, err := database.NewPool(context.Background(), proxied, "trellis-test", 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	direct, err := database.NewPool(context.Background(), db.AppURL, "trellis-test", 2, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(direct.Close)
	return proxy, database.NewTxManager(pool, nil, "billing_rw", false), database.NewTxManager(direct, nil, "billing_rw", false)
}

// §11.7a, database connection loss: operations fail fast with
// ErrUnavailable, and nothing is half committed.
func TestALostConnectionIsUnavailableAndCommitsNothing(t *testing.T) {
	t.Parallel()
	proxy, billing, direct := viaProxy(t, "")
	tenant := uuid.New()
	err := billing.WithinTx(context.Background(), database.Tenant(tenant), func(ctx context.Context) error {
		if err := insertInvoice(ctx, billing, "first"); err != nil {
			return err
		}
		proxy.Cut() // the network fails between two writes of one transaction
		return insertInvoice(ctx, billing, "second")
	})
	if !errors.Is(err, apperr.ErrUnavailable) {
		t.Fatalf("got %v, want ErrUnavailable", err)
	}
	if n := countInvoices(context.Background(), t, direct, tenant); n != 0 {
		t.Fatalf("%d rows committed from a transaction whose connection was lost", n)
	}
	// The pool recovers on its own once the network does.
	if err := billing.WithinTx(context.Background(), database.Tenant(tenant), func(ctx context.Context) error {
		return insertInvoice(ctx, billing, "after")
	}); err != nil {
		t.Fatalf("after the cut: %v", err)
	}
	if n := countInvoices(context.Background(), t, direct, tenant); n != 1 {
		t.Fatalf("%d rows, want the one written after the cut", n)
	}
}

func TestARefusedOrUnreachableServerFailsFast(t *testing.T) {
	t.Parallel()
	for name, fault := range map[string]func(*testkit.Proxy){
		"refused":     (*testkit.Proxy).Refuse,
		"unreachable": (*testkit.Proxy).Blackhole,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			proxy, billing, _ := viaProxy(t, "1") // seconds; production defaults to 5
			fault(proxy)
			start := time.Now()
			err := billing.WithinTx(context.Background(), database.Tenant(uuid.New()), func(ctx context.Context) error {
				t.Error("fn ran without a connection")
				return nil
			})
			if !errors.Is(err, apperr.ErrUnavailable) {
				t.Fatalf("got %v, want ErrUnavailable", err)
			}
			if took := time.Since(start); took > 5*time.Second {
				t.Fatalf("failing took %s; it must not wait for the caller's deadline", took)
			}
			proxy.Restore()
			if err := billing.WithinTx(context.Background(), database.Tenant(uuid.New()), func(ctx context.Context) error {
				return insertInvoice(ctx, billing, "back")
			}); err != nil {
				t.Fatalf("after Restore: %v", err)
			}
		})
	}
}

// The caller's own deadline is not the database's fault.
func TestACancelledCallerIsNotUnavailable(t *testing.T) {
	t.Parallel()
	proxy, billing, _ := viaProxy(t, "")
	proxy.Blackhole()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	err := billing.WithinTx(ctx, database.Tenant(uuid.New()), func(context.Context) error { return nil })
	if err == nil || errors.Is(err, apperr.ErrUnavailable) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want the caller's deadline, not ErrUnavailable", err)
	}
}
