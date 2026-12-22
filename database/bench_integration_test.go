//go:build integration

package database_test

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/database"
)

// Phase 3 benchmark: what a TxManager transaction (SET LOCAL ROLE, tenant
// setting, hooks) costs over a bare pgx transaction doing the same insert.
//
//	go test -tags=integration -run '^$' -bench Transaction -benchmem ./database
func BenchmarkTransaction(b *testing.B) {
	db := pg.DB(b)
	pool, err := database.NewPool(context.Background(), db.AppURL, "bench", 4, 1)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(pool.Close)
	billing := database.NewTxManager(pool, nil, "billing_rw", false)
	tenant := uuid.New()
	ctx := context.Background()

	b.Run("bare pgx", func(b *testing.B) {
		for b.Loop() {
			tx, err := pool.Begin(ctx)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := tx.Exec(ctx, `SET LOCAL ROLE billing_rw`); err != nil {
				b.Fatal(err)
			}
			if _, err := tx.Exec(ctx, `SELECT set_config('app.tenant_id', $1, true)`, tenant.String()); err != nil {
				b.Fatal(err)
			}
			if _, err := tx.Exec(ctx, `INSERT INTO billing.invoices (tenant_id, note) VALUES ($1, 'bench')`, tenant); err != nil {
				b.Fatal(err)
			}
			if err := tx.Commit(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("TxManager", func(b *testing.B) {
		for b.Loop() {
			if err := billing.WithinTx(ctx, database.Tenant(tenant), func(ctx context.Context) error {
				return insertInvoice(ctx, billing, "bench")
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
}
