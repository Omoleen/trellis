package testkit

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
)

// HoldLocks opens a transaction on url (usually a database's OwnerURL), runs
// each statement in it (LOCK TABLE ..., SELECT ... FOR UPDATE) and keeps the
// locks until release is called or the test ends: the lock contention of
// BASE §11.7a. Code under test that needs them blocks until then.
func HoldLocks(t testing.TB, url string, statements ...string) (release func()) {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range statements {
		if _, err := tx.Exec(ctx, s); err != nil {
			t.Fatalf("HoldLocks: %s: %v", s, err)
		}
	}
	done := false
	release = func() {
		if done {
			return
		}
		done = true
		_ = tx.Rollback(ctx) // nothing was written; rollback only drops the locks
		_ = conn.Close(ctx)
	}
	t.Cleanup(release)
	return release
}
