//go:build integration

package database_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/omoleen/trellis/database"
)

// pipeTx: each transaction's BEGIN, role and tenant ride with its first
// statement. The guarantees are those of an ordinary transaction.
func TestPipelinedTransactions(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	ctx := context.Background()
	tenant := uuid.New()

	t.Run("the first statement runs as the domain role and tenant, on every pooled connection", func(t *testing.T) {
		for range 20 { // more transactions than pooled connections: cached and uncached statements both
			var role, tid string
			err := m.orders.ReadTx(ctx, database.Tenant(tenant), func(ctx context.Context) error {
				return m.orders.Conn(ctx).QueryRow(ctx, "SELECT current_user, current_setting('app.tenant_id')").Scan(&role, &tid)
			})
			if err != nil || role != "orders_rw" || tid != tenant.String() {
				t.Fatalf("got %q %q %v, want orders_rw and the tenant", role, tid, err)
			}
		}
	})

	t.Run("a failed statement aborts the transaction and the commit reports it", func(t *testing.T) {
		err := m.orders.WithinTx(ctx, database.Tenant(tenant), func(ctx context.Context) error {
			_, _ = m.orders.Conn(ctx).Exec(ctx, "SELECT 1/0") // swallowed by fn: the commit must still fail
			return nil
		})
		if !errors.Is(err, pgx.ErrTxCommitRollback) {
			t.Fatalf("got %v, want the commit to report the rollback", err)
		}
	})

	t.Run("no rows is ErrNoRows, as pgx's QueryRow", func(t *testing.T) {
		err := m.orders.ReadTx(ctx, database.Tenant(tenant), func(ctx context.Context) error {
			var n int
			return m.orders.Conn(ctx).QueryRow(ctx, "SELECT 1 WHERE false").Scan(&n)
		})
		if !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("got %v", err)
		}
	})

	t.Run("a transaction with no statement commits", func(t *testing.T) {
		if err := m.orders.WithinTx(ctx, database.Tenant(tenant), func(context.Context) error { return nil }); err != nil {
			t.Fatal(err)
		}
	})
}
