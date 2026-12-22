//go:build integration

package migrate_test

import (
	"time"

	"github.com/omoleen/trellis/database/backfill"
)

// A data migration as an app writes it. The file name is the migration's
// name and version (Register reads it), so this test file is named like one.
func init() {
	backfill.Register(backfill.Spec{
		Statement: `
			UPDATE public.notes SET upper = upper(body)
			WHERE id IN (
				SELECT id FROM public.notes WHERE upper IS NULL
				LIMIT $1 FOR UPDATE SKIP LOCKED)`,
		BatchSize: 10,
		Pause:     time.Millisecond,
	})
}
