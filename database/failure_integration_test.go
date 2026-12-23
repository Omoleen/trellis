//go:build integration

package database_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/database"
)

func TestNestedCallsBackIntoTheCallerUseTheCallersRole(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	tenant := database.Tenant(uuid.New())
	// orders -> billing -> orders: the innermost write must run as orders_rw again.
	err := m.orders.WithinTx(context.Background(), tenant, func(ctx context.Context) error {
		return m.billing.WithinTx(ctx, tenant, func(ctx context.Context) error {
			if err := insertInvoice(ctx, m.billing, "billing part"); err != nil {
				return err
			}
			return m.orders.WithinTx(ctx, tenant, func(ctx context.Context) error {
				_, err := m.orders.Conn(ctx).Exec(ctx,
					`INSERT INTO orders.orders (tenant_id) VALUES (NULLIF(current_setting('app.tenant_id', true), '')::uuid)`)
				return err
			})
		})
	})
	if err != nil {
		t.Fatalf("orders code called back from billing could not write orders: %v", err)
	}
}

func TestPlatformScopeCannotWriteTenantRows(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	err := m.billing.WithinTx(context.Background(), database.Platform(), func(ctx context.Context) error {
		_, err := m.billing.Conn(ctx).Exec(ctx, `INSERT INTO billing.invoices (tenant_id) VALUES ($1)`, uuid.Nil)
		return err
	})
	if err == nil || !strings.Contains(err.Error(), "row-level security") {
		t.Fatalf("got %v; a platform-scope transaction wrote a tenant row", err)
	}
}

func TestBeginFailureIsReturned(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	m.pool.Close()
	err := m.billing.WithinTx(context.Background(), database.Tenant(uuid.New()), func(context.Context) error {
		t.Error("fn ran without a transaction")
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "begin") {
		t.Fatalf("got %v, want the begin error", err)
	}
}

// An unknown role fails the transaction at its first statement, which
// carries BEGIN and the role (pipelined): no statement runs under the
// connection's own role, and the error names the role. Joining another
// domain's transaction as it fails at the role switch, before fn runs.
func TestUnknownRoleFailsAtTheFirstStatement(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	nobody := database.NewTxManager(m.pool, nil, "nobody_rw", false)
	tenant := database.Tenant(uuid.New())
	first := func(ctx context.Context) error {
		_, err := nobody.Conn(ctx).Exec(ctx, "SELECT 1")
		return err
	}
	if err := nobody.WithinTx(context.Background(), tenant, first); err == nil || !strings.Contains(err.Error(), "begin as nobody_rw") || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("outermost: got %v, want the begin error naming the role", err)
	}
	var ran atomic.Bool
	err := m.orders.WithinTx(context.Background(), tenant, func(ctx context.Context) error {
		return nobody.WithinTx(ctx, tenant, func(context.Context) error { ran.Store(true); return nil })
	})
	if err == nil || !strings.Contains(err.Error(), "set role") {
		t.Fatalf("joined: got %v, want a set role error", err)
	}
	if ran.Load() {
		t.Fatal("fn ran under the wrong role")
	}
}

func TestCommitFailureIsReturnedAndSkipsAfterCommit(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	tenant := uuid.New()
	var after atomic.Bool
	err := m.billing.WithinTx(context.Background(), database.Tenant(tenant), func(ctx context.Context) error {
		for range 2 { // a duplicate, caught only at COMMIT (deferred constraint)
			if _, err := m.billing.Conn(ctx).Exec(ctx,
				`INSERT INTO billing.numbers (tenant_id, n) VALUES (NULLIF(current_setting('app.tenant_id', true), '')::uuid, 1)`); err != nil {
				return err
			}
		}
		return database.AfterCommit(ctx, func(context.Context) { after.Store(true) })
	})
	if err == nil || !strings.Contains(err.Error(), "commit") || !strings.Contains(err.Error(), "numbers_unique") {
		t.Fatalf("got %v, want the commit's constraint error", err)
	}
	if after.Load() {
		t.Fatal("AfterCommit ran for a failed commit")
	}
}

func TestSavepointInAnAbortedTransactionFails(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	err := m.billing.WithinTx(context.Background(), database.Tenant(uuid.New()), func(ctx context.Context) error {
		_, _ = m.billing.Conn(ctx).Exec(ctx, `SELECT 1/0`) // ignored: the transaction is now aborted
		spErr := m.billing.Savepoint(ctx, func(context.Context) error { return nil })
		if spErr == nil || !strings.Contains(spErr.Error(), "savepoint") {
			t.Errorf("got %v, want the savepoint error", spErr)
		}
		return spErr
	})
	if err == nil {
		t.Fatal("the transaction committed after an aborted statement")
	}
}

func TestSwallowedErrorInsideASavepointFailsTheRelease(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	err := m.billing.WithinTx(context.Background(), database.Tenant(uuid.New()), func(ctx context.Context) error {
		return m.billing.Savepoint(ctx, func(ctx context.Context) error {
			_, _ = m.billing.Conn(ctx).Exec(ctx, `SELECT 1/0`) // a bug: the error is dropped
			return nil
		})
	})
	if err == nil || !strings.Contains(err.Error(), "release savepoint") {
		t.Fatalf("got %v, want the release to fail", err)
	}
}

func TestCommitHooksAreRefusedInReadOnlyTransactions(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	err := m.billing.ReadTx(context.Background(), database.Tenant(uuid.New()), func(ctx context.Context) error {
		if err := database.BeforeCommit(ctx, func(context.Context) error { return nil }); !errors.Is(err, database.ErrReadOnlyTx) {
			t.Errorf("BeforeCommit: got %v", err)
		}
		if err := database.AfterCommit(ctx, func(context.Context) {}); !errors.Is(err, database.ErrReadOnlyTx) {
			t.Errorf("AfterCommit: got %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
