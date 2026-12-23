//go:build integration

package events_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/omoleen/trellis/testkit"
)

// Many transactions publishing at once commit out of txid order, while the
// dispatcher runs. Every event must get its delivery job: none skipped, none
// doubled (§7.5).
func TestConcurrentPublishersWhileDispatchingLoseNothing(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	var in inbox
	sub := subscriber(w, "orders.stress", "now", &in)
	a := w.start(t, false, sub)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	const publishers, each = 32, 40
	var total atomic.Int64
	var wg sync.WaitGroup
	for range publishers {
		wg.Go(func() {
			for range each {
				w.publish(t, a, total.Add(1), true)
			}
		})
	}
	// The dispatcher starts behind a backlog larger than its batch, while
	// the publishers go on, as a worker starting under load does.
	testkit.Eventually(t, 30*time.Second, func() (bool, error) { return total.Load() >= 300, nil })
	var dispatching sync.WaitGroup
	dispatching.Go(func() {
		for ctx.Err() == nil {
			_, _ = a.dispatcher.DispatchOnce(ctx)
		}
	})
	wg.Wait()
	owner, err := pgx.Connect(context.Background(), w.owner)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Close(context.Background()) })
	var jobs, distinct int
	testkit.Eventually(t, 30*time.Second, func() (bool, error) {
		err := owner.QueryRow(context.Background(), `
			SELECT count(*), count(DISTINCT (args->>'m')::jsonb->'payload'->'event'->>'event_id')
			FROM river.river_job WHERE kind = 'events.delivery.orders.stress'`).Scan(&jobs, &distinct)
		return jobs >= publishers*each, err
	})
	stop()
	dispatching.Wait()
	if jobs != publishers*each || distinct != jobs {
		t.Fatalf("%d delivery jobs (%d distinct) for %d events", jobs, distinct, publishers*each)
	}
}
