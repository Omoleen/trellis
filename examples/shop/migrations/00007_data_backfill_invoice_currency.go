package migrations

import "github.com/omoleen/trellis/database/backfill"

// Backfill (M3): invoices written before currencies existed were in USD.
func init() {
	backfill.Register(backfill.Spec{
		Statement: `
			UPDATE billing.invoices SET currency = 'USD'
			WHERE (tenant_id, id) IN (
				SELECT tenant_id, id FROM billing.invoices
				WHERE currency IS NULL
				LIMIT $1
				FOR UPDATE SKIP LOCKED)`,
	})
}
