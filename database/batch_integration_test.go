//go:build integration

package database_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/database"
)

// A transaction's batch is flushed once before commit, with the items of
// released savepoints and without those of rolled-back ones.
func TestBeforeCommitBatchFollowsSavepoints(t *testing.T) {
	t.Parallel()
	m := setup(t, false)
	ctx := context.Background()
	type key struct{}
	var flushed [][]any
	flush := func(_ context.Context, items []any) error { flushed = append(flushed, items); return nil }
	err := m.orders.WithinTx(ctx, database.Tenant(uuid.New()), func(ctx context.Context) error {
		if err := database.BeforeCommitBatch(ctx, key{}, "a", flush); err != nil {
			return err
		}
		if err := m.orders.Savepoint(ctx, func(ctx context.Context) error {
			return database.BeforeCommitBatch(ctx, key{}, "kept", flush)
		}); err != nil {
			return err
		}
		_ = m.orders.Savepoint(ctx, func(ctx context.Context) error {
			if err := database.BeforeCommitBatch(ctx, key{}, "dropped", flush); err != nil {
				return err
			}
			return errors.New("roll this savepoint back")
		})
		return database.BeforeCommitBatch(ctx, key{}, "b", flush)
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(flushed) != 1 || !slices.Equal(flushed[0], []any{"a", "kept", "b"}) {
		t.Fatalf("flushed %v, want one flush of a, kept, b in order", flushed)
	}
	if err := m.orders.ReadTx(ctx, database.Tenant(uuid.New()), func(ctx context.Context) error {
		return database.BeforeCommitBatch(ctx, key{}, "x", flush)
	}); !errors.Is(err, database.ErrReadOnlyTx) {
		t.Fatalf("got %v, want read-only transactions refused", err)
	}
}
