//go:build integration

package backfill_test

import (
	"context"
	"database/sql"
	"sync/atomic"

	"github.com/omoleen/trellis/database/backfill"
)

const scripted = "00002_data_scripted_test"

// scriptedBatch lets one test decide what the next batch does. Only one test
// uses this backfill.
var scriptedBatch atomic.Pointer[func(ctx context.Context, tx *sql.Tx, limit int) (int64, error)]

func init() {
	backfill.Register(backfill.Spec{
		Batch: func(ctx context.Context, tx *sql.Tx, limit int) (int64, error) {
			return (*scriptedBatch.Load())(ctx, tx, limit)
		},
		BatchSize:   10,
		Pause:       1,
		LockTimeout: 100 * 1e6, // 100ms
	})
}
