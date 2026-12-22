//go:build integration

package events_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/omoleen/trellis/events"
)

// Events are taken in transaction-id order as numbers. A batch sorted as
// text puts "1000" before "999", so once ids cross a power of ten a batch
// that hits its limit moves the cursor past events it never delivered: on a
// fresh database, at 999 -> 1000; on a long-lived one, at every power of
// ten. Found by the framework benchmark (txids 919-999 never delivered).
func TestBatchesFollowNumericTransactionOrderAcrossAPowerOfTen(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	var in inbox
	sub := subscriber(w, "orders.order", "now", &in)
	a := w.start(t, false, sub)
	for i := range 4 {
		w.publish(t, a, int64(i), true)
	}
	owner, err := pgx.Connect(context.Background(), w.owner)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Close(context.Background()) })
	// The four events get ids 998, 999, 1000 and 1001, in position order,
	// and the cursor goes back to before them all.
	if _, err := owner.Exec(context.Background(), `
		UPDATE platform.events e SET txid = (997 + o.n)::text::xid8
		FROM (SELECT position, row_number() OVER (ORDER BY position) AS n FROM platform.events) o
		WHERE e.position = o.position;
		UPDATE platform.event_cursors SET txid = '0', position = 0 WHERE subscriber = 'orders.order'`); err != nil {
		t.Fatal(err)
	}
	d := events.NewDispatcher(a.bus, w.platform, 2) // batches smaller than the backlog
	for {
		n, err := d.DispatchOnce(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
	}
	var delivered int
	if err := owner.QueryRow(context.Background(), `SELECT count(*) FROM river.river_job WHERE kind = 'events.delivery.orders.order'`).Scan(&delivered); err != nil {
		t.Fatal(err)
	}
	if delivered != 4 {
		t.Fatalf("%d of 4 events delivered across txids 998-1001", delivered)
	}
}
