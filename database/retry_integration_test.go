//go:build integration

package database_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/database"
)

func raise(ctx context.Context, m *database.TxManager, code string) error {
	_, err := m.Conn(ctx).Exec(ctx, `DO $$ BEGIN RAISE EXCEPTION 'simulated' USING ERRCODE = '`+code+`'; END $$`)
	return err
}

func TestRetryStopsAfterMaxAttempts(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	var attempts atomic.Int32
	err := m.billing.WithinTx(context.Background(), database.Tenant(uuid.New()), func(ctx context.Context) error {
		attempts.Add(1)
		return raise(ctx, m.billing, "40001")
	})
	if err == nil {
		t.Fatal("a failure on every attempt succeeded")
	}
	if got := attempts.Load(); got != 4 {
		t.Fatalf("fn ran %d times, want 4 (first try + 3 retries)", got)
	}
}

func TestDeadlockIsRetried(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	var attempts atomic.Int32
	err := m.billing.WithinTx(context.Background(), database.Tenant(uuid.New()), func(ctx context.Context) error {
		if attempts.Add(1) == 1 {
			return raise(ctx, m.billing, "40P01")
		}
		return nil
	})
	if err != nil || attempts.Load() != 2 {
		t.Fatalf("err=%v attempts=%d, want nil and 2", err, attempts.Load())
	}
}

func TestOtherErrorsAreNotRetried(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	var attempts atomic.Int32
	err := m.billing.WithinTx(context.Background(), database.Tenant(uuid.New()), func(ctx context.Context) error {
		attempts.Add(1)
		return raise(ctx, m.billing, "23505") // unique violation
	})
	if err == nil || attempts.Load() != 1 {
		t.Fatalf("err=%v attempts=%d, want an error after 1 attempt", err, attempts.Load())
	}
}

func TestRetryGivesUpWhenTheCallerCancels(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	start := time.Now()
	err := m.billing.WithinTx(ctx, database.Tenant(uuid.New()), func(ctx context.Context) error {
		cancel() // the caller leaves while the first attempt fails
		return raise(context.WithoutCancel(ctx), m.billing, "40001")
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled joined with the failure", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("kept retrying after cancellation")
	}
}

func TestReadWriteCannotNestInReadOnly(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	tenant := database.Tenant(uuid.New())
	err := m.billing.ReadTx(context.Background(), tenant, func(ctx context.Context) error {
		return m.billing.WithinTx(ctx, tenant, func(context.Context) error { return nil })
	})
	if err == nil || !strings.Contains(err.Error(), "read-only") {
		t.Fatalf("got %v, want a nesting error", err)
	}
}

func TestPlatformScopeSeesNoTenantRows(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	ctx := context.Background()
	tenant := uuid.New()
	if err := m.billing.WithinTx(ctx, database.Tenant(tenant), func(ctx context.Context) error {
		return insertInvoice(ctx, m.billing, "tenant row")
	}); err != nil {
		t.Fatal(err)
	}
	var n int
	err := m.billing.ReadTx(ctx, database.Platform(), func(ctx context.Context) error {
		if _, ok := database.CurrentTenant(ctx); ok {
			t.Error("platform scope reported a tenant")
		}
		return m.billing.Conn(ctx).QueryRow(ctx, `SELECT count(*) FROM billing.invoices`).Scan(&n)
	})
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("platform scope saw %d tenant rows", n)
	}
}

func TestTransactionContextReportsItsTenant(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	tenant := uuid.New()
	err := m.billing.ReadTx(context.Background(), database.Tenant(tenant), func(ctx context.Context) error {
		if !database.InTx(ctx) {
			t.Error("InTx false inside a transaction")
		}
		if _, ok := database.TxFromContext(ctx); !ok {
			t.Error("TxFromContext found nothing")
		}
		if got, ok := database.CurrentTenant(ctx); !ok || got != tenant {
			t.Errorf("CurrentTenant = %v, %v", got, ok)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestReleasedSavepointKeepsItsHooks(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	ctx := context.Background()
	tenant := uuid.New()
	var before, after atomic.Bool
	err := m.billing.WithinTx(ctx, database.Tenant(tenant), func(ctx context.Context) error {
		return m.billing.Savepoint(ctx, func(ctx context.Context) error {
			if err := insertInvoice(ctx, m.billing, "in savepoint"); err != nil {
				return err
			}
			if err := database.BeforeCommit(ctx, func(context.Context) error { before.Store(true); return nil }); err != nil {
				return err
			}
			return database.AfterCommit(ctx, func(context.Context) { after.Store(true) })
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	if !before.Load() || !after.Load() {
		t.Fatalf("hooks from a released savepoint: before=%v after=%v, want both", before.Load(), after.Load())
	}
	if got := countInvoices(ctx, t, m.billing, tenant); got != 1 {
		t.Fatalf("got %d invoices, want 1", got)
	}
}
