//go:build integration

package backfill_test

import "github.com/omoleen/trellis/database/backfill"

const markItems = "00001_data_mark_items_test"

func init() {
	backfill.Register(backfill.Spec{
		Statement: `UPDATE public.items SET done = true
			WHERE id IN (SELECT id FROM public.items WHERE NOT done LIMIT $1 FOR UPDATE SKIP LOCKED)`,
		BatchSize: 10,
		Pause:     1,
	})
}
