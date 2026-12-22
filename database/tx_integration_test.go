//go:build integration

package database_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omoleen/trellis/database"
)

type managers struct {
	pool    *pgxpool.Pool
	billing *database.TxManager
	orders  *database.TxManager
}

func setup(t *testing.T, strictBilling bool) managers {
	t.Helper()
	db := pg.DB(t)
	pool, err := database.NewPool(context.Background(), db.AppURL, "trellis-test", 5, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return managers{
		pool:    pool,
		billing: database.NewTxManager(pool, nil, "billing_rw", strictBilling),
		orders:  database.NewTxManager(pool, nil, "orders_rw", false),
	}
}

func insertInvoice(ctx context.Context, m *database.TxManager, note string) error {
	_, err := m.Conn(ctx).Exec(ctx,
		`INSERT INTO billing.invoices (tenant_id, note) VALUES (NULLIF(current_setting('app.tenant_id', true), '')::uuid, $1)`, note)
	return err
}

func countInvoices(ctx context.Context, t *testing.T, m *database.TxManager, tenant uuid.UUID) int {
	t.Helper()
	var n int
	err := m.ReadTx(ctx, database.Tenant(tenant), func(ctx context.Context) error {
		return m.Conn(ctx).QueryRow(ctx, `SELECT count(*) FROM billing.invoices`).Scan(&n)
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestTenantIsolation(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	ctx := context.Background()
	a, b := uuid.New(), uuid.New()
	if err := m.billing.WithinTx(ctx, database.Tenant(a), func(ctx context.Context) error {
		return insertInvoice(ctx, m.billing, "for a")
	}); err != nil {
		t.Fatal(err)
	}
	if got := countInvoices(ctx, t, m.billing, a); got != 1 {
		t.Fatalf("tenant a sees %d invoices, want 1", got)
	}
	if got := countInvoices(ctx, t, m.billing, b); got != 0 {
		t.Fatalf("tenant b sees %d of tenant a's invoices", got)
	}
}

func TestWriteForAnotherTenantIsRejected(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	ctx := context.Background()
	err := m.billing.WithinTx(ctx, database.Tenant(uuid.New()), func(ctx context.Context) error {
		_, err := m.billing.Conn(ctx).Exec(ctx, `INSERT INTO billing.invoices (tenant_id) VALUES ($1)`, uuid.New())
		return err
	})
	if err == nil || !strings.Contains(err.Error(), "row-level security") {
		t.Fatalf("got %v, want a row-level security violation", err)
	}
}

func TestOutsideATransactionNothingIsReadable(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	ctx := context.Background()
	var n int
	err := m.billing.Conn(ctx).QueryRow(ctx, `SELECT count(*) FROM billing.invoices`).Scan(&n)
	if err == nil || !strings.Contains(err.Error(), "permission denied") {
		t.Fatalf("got %v, want permission denied (app_rw is NOINHERIT)", err)
	}
}

func TestDomainRoleCannotWriteAnotherDomain(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	ctx := context.Background()
	err := m.orders.WithinTx(ctx, database.Tenant(uuid.New()), func(ctx context.Context) error {
		return insertInvoice(ctx, m.orders, "orders writing billing directly")
	})
	if err == nil || !strings.Contains(err.Error(), "permission denied") {
		t.Fatalf("got %v, want permission denied", err)
	}
}

func TestCrossDomainCallSwitchesRoleAndStaysAtomic(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	ctx := context.Background()
	tenant := uuid.New()
	boom := errors.New("orders failed after billing wrote")
	err := m.orders.WithinTx(ctx, database.Tenant(tenant), func(ctx context.Context) error {
		if _, err := m.orders.Conn(ctx).Exec(ctx,
			`INSERT INTO orders.orders (tenant_id) VALUES (NULLIF(current_setting('app.tenant_id', true), '')::uuid)`); err != nil {
			return err
		}
		// billing's code, called from orders inside the same transaction
		if err := m.billing.WithinTx(ctx, database.Tenant(tenant), func(ctx context.Context) error {
			return insertInvoice(ctx, m.billing, "via port")
		}); err != nil {
			return err
		}
		// back in orders: the role is orders_rw again
		if err := insertInvoice(ctx, m.orders, "must fail"); err == nil {
			return errors.New("role was not switched back to orders_rw")
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("got %v, want %v", err, boom)
	}
	if got := countInvoices(ctx, t, m.billing, tenant); got != 0 {
		t.Fatalf("billing's write survived the rollback: %d invoices", got)
	}
}

func TestStrictDomainRefusesSharedTransaction(t *testing.T) {
	t.Parallel()
	m := setup(t, true)
	ctx := context.Background()
	tenant := database.Tenant(uuid.New()) // the same tenant: only strictness can refuse the join
	err := m.orders.WithinTx(ctx, tenant, func(ctx context.Context) error {
		return m.billing.WithinTx(ctx, tenant, func(ctx context.Context) error { return nil })
	})
	if err == nil || !strings.Contains(err.Error(), "strict") {
		t.Fatalf("got %v, want strict billing to refuse an orders transaction", err)
	}
}

func TestNestedCallCannotChangeTenant(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	ctx := context.Background()
	err := m.billing.WithinTx(ctx, database.Tenant(uuid.New()), func(ctx context.Context) error {
		return m.billing.WithinTx(ctx, database.Tenant(uuid.New()), func(ctx context.Context) error { return nil })
	})
	if err == nil || !strings.Contains(err.Error(), "tenant scope") {
		t.Fatalf("got %v, want a scope error", err)
	}
}

func TestReadTxIsReadOnly(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	ctx := context.Background()
	err := m.billing.ReadTx(ctx, database.Tenant(uuid.New()), func(ctx context.Context) error {
		return insertInvoice(ctx, m.billing, "nope")
	})
	if err == nil || !strings.Contains(err.Error(), "read-only") {
		t.Fatalf("got %v, want a read-only transaction error", err)
	}
}

func TestSavepointRollsBackOnlyItsWorkAndHooks(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	ctx := context.Background()
	tenant := uuid.New()
	var hookRan atomic.Bool
	err := m.billing.WithinTx(ctx, database.Tenant(tenant), func(ctx context.Context) error {
		if err := insertInvoice(ctx, m.billing, "kept"); err != nil {
			return err
		}
		spErr := m.billing.Savepoint(ctx, func(ctx context.Context) error {
			if err := insertInvoice(ctx, m.billing, "dropped"); err != nil {
				return err
			}
			if err := database.AfterCommit(ctx, func(context.Context) { hookRan.Store(true) }); err != nil {
				return err
			}
			return errors.New("fail inside savepoint")
		})
		if spErr == nil {
			return errors.New("savepoint error was swallowed")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := countInvoices(ctx, t, m.billing, tenant); got != 1 {
		t.Fatalf("got %d invoices, want 1 (only the savepoint's insert rolled back)", got)
	}
	if hookRan.Load() {
		t.Fatal("a hook registered in a rolled-back savepoint ran")
	}
}

func TestBeforeCommitErrorAbortsTheCommit(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	ctx := context.Background()
	tenant := uuid.New()
	var after atomic.Bool
	err := m.billing.WithinTx(ctx, database.Tenant(tenant), func(ctx context.Context) error {
		if err := insertInvoice(ctx, m.billing, "x"); err != nil {
			return err
		}
		if err := database.AfterCommit(ctx, func(context.Context) { after.Store(true) }); err != nil {
			return err
		}
		return database.BeforeCommit(ctx, func(context.Context) error { return errors.New("hook refused") })
	})
	if err == nil {
		t.Fatal("commit went ahead despite the hook's error")
	}
	if got := countInvoices(ctx, t, m.billing, tenant); got != 0 {
		t.Fatalf("got %d invoices after an aborted commit", got)
	}
	if after.Load() {
		t.Fatal("AfterCommit ran for a transaction that did not commit")
	}
}

func TestContextCommitHookRunsInWriteTransactionsOnly(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	var calls atomic.Int32
	ctx := database.WithCommitHook(context.Background(), func(context.Context) error {
		calls.Add(1)
		return nil
	})
	tenant := uuid.New()
	if err := m.billing.ReadTx(ctx, database.Tenant(tenant), func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := m.billing.WithinTx(ctx, database.Tenant(tenant), func(ctx context.Context) error {
		return insertInvoice(ctx, m.billing, "x")
	}); err != nil {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("hook ran %d times, want once (write transaction only)", got)
	}
}

func TestSerializationFailureIsRetried(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	ctx := context.Background()
	tenant := uuid.New()
	var attempts atomic.Int32
	err := m.billing.WithinTx(ctx, database.Tenant(tenant), func(ctx context.Context) error {
		if err := insertInvoice(ctx, m.billing, "once"); err != nil {
			return err
		}
		if attempts.Add(1) == 1 {
			_, err := m.billing.Conn(ctx).Exec(ctx,
				`DO $$ BEGIN RAISE EXCEPTION 'simulated' USING ERRCODE = '40001'; END $$`)
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("fn ran %d times, want 2", got)
	}
	if got := countInvoices(ctx, t, m.billing, tenant); got != 1 {
		t.Fatalf("got %d invoices, want 1 (the failed attempt rolled back)", got)
	}
}

func TestCommitSurvivesCallerCancellation(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	tenant := uuid.New()
	ctx, cancel := context.WithCancel(context.Background())
	err := m.billing.WithinTx(ctx, database.Tenant(tenant), func(ctx context.Context) error {
		if err := insertInvoice(ctx, m.billing, "committed anyway"); err != nil {
			return err
		}
		cancel() // the client goes away after the last write
		return nil
	})
	if err != nil {
		t.Fatalf("commit failed after caller cancellation: %v", err)
	}
	if got := countInvoices(context.Background(), t, m.billing, tenant); got != 1 {
		t.Fatalf("got %d invoices, want 1", got)
	}
}
