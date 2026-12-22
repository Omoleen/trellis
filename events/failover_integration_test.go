//go:build integration

package events_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/omoleen/trellis/testkit"
)

// §11.7a, dispatcher replica dies: a dispatcher is killed while it holds a
// cursor's lock mid-batch (its delivery inserts are blocked). Another
// replica continues from the cursor; nothing is lost or doubled.
func TestADispatcherKilledMidBatchLosesAndDoublesNothing(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	var in inbox
	sub := subscriber(w, "orders.failover", "now", &in)
	// a is insert-only: no River consumer or maintenance runs while the lock
	// below is held, so nothing else holds the event horizon back.
	a := w.start(t, false, sub)
	for i := range 10 {
		w.publish(t, a, int64(i), true)
	}
	// Delivery jobs cannot be inserted while the owner holds this lock, so
	// a's batch stops after locking the cursor, partway through.
	release := testkit.HoldLocks(t, w.owner, `LOCK TABLE river.river_job IN SHARE MODE`)
	owner, err := pgx.Connect(context.Background(), w.owner)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Close(context.Background()) })
	// The event horizon is server-wide (§7.5): a transaction open anywhere on
	// the server can hide the events for a while, and the dispatcher then
	// returns with nothing to do. Try again until one attempt is blocked
	// mid-batch, holding the cursor it claimed.
	var pid int
	var died chan error
	testkit.Eventually(t, 60*time.Second, func() (bool, error) {
		if died == nil {
			died = make(chan error, 1)
			go func() { _, err := a.dispatcher.DispatchOnce(context.Background()); died <- err }()
		}
		select {
		case err := <-died:
			died = nil // returned before blocking: nothing visible yet
			return false, err
		default:
		}
		err := owner.QueryRow(context.Background(), `
			SELECT a.pid FROM pg_stat_activity a
			JOIN pg_locks l ON l.pid = a.pid AND l.relation = 'platform.event_cursors'::regclass AND l.granted
			WHERE a.datname = current_database() AND a.wait_event_type = 'Lock'`).Scan(&pid)
		return err == nil, nil
	})
	if _, err := owner.Exec(context.Background(), `SELECT pg_terminate_backend($1)`, pid); err != nil {
		t.Fatal(err)
	}
	if err := <-died; err == nil {
		t.Fatal("the killed dispatcher reported success")
	}
	release()

	b := w.start(t, true, sub) // the replica that survives
	testkit.Eventually(t, 30*time.Second, func() (bool, error) {
		dispatch(t, b)
		return len(in.totals()) >= 10, nil
	})
	seen := map[int64]int{}
	for _, v := range in.totals() {
		seen[v]++
	}
	for v, n := range seen {
		if n != 1 {
			t.Fatalf("event %d delivered %d times", v, n)
		}
	}
	if len(seen) != 10 {
		t.Fatalf("%d distinct events delivered, want 10", len(seen))
	}
}
