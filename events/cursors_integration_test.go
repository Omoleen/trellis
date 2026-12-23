//go:build integration

package events_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/events"
	"github.com/omoleen/trellis/jobs"
	"github.com/omoleen/trellis/jobs/postgres"
	"github.com/omoleen/trellis/testkit"
)

// A binary that publishes before any worker has run (an API on a new
// deployment) loses nothing: the bus creates its subscriptions' cursors
// before its first event commits, so a dispatcher started later delivers
// that event.
func TestAnEventPublishedBeforeAnyCursorExistsIsDelivered(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	var in inbox
	pool, err := database.NewPool(context.Background(), w.db, "events-api", 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	q := jobs.New(slog.New(slog.DiscardHandler), time.Now)
	bus := events.NewBus(q, pool, time.Now, "billing") // no EnsureCursors anywhere
	bus.Retain(InvoiceCreatedV1{}.EventType())
	bus.Subscribe(subscriber(w, "orders.early", "now", &in))
	d, err := postgres.New(pool, q, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	q.Attach(d)
	api := binary{bus: bus, queue: q}
	w.publish(t, api, 42, true)

	worker := w.start(t, true, subscriber(w, "orders.early", "now", &in)) // EnsureCursors finds the cursor made
	dispatchUntil(t, worker, 1)
	testkit.Eventually(t, 30*time.Second, func() (bool, error) {
		got := in.totals()
		return len(got) == 1 && got[0] == 42, nil
	})
}
