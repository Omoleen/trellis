//go:build integration

package events_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/events"
	"github.com/omoleen/trellis/jobs"
	"github.com/omoleen/trellis/testkit"
)

// An event type that is not retained is delivered directly: each
// subscriber's delivery job is inserted in the publishing transaction.
func TestADirectEventIsDeliveredOnceAndNeverLogged(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	var in inbox
	b := w.startWith(t, false, true, subscriber(w, "orders.direct", "now", &in))
	w.publish(t, b, 7, true)
	w.publish(t, b, 8, false) // rolled back: never delivered
	testkit.Eventually(t, 30*time.Second, func() (bool, error) { return len(in.totals()) >= 1, nil })
	<-time.After(500 * time.Millisecond) // a duplicate or the rolled-back event would land meanwhile
	if got := in.totals(); len(got) != 1 || got[0] != 7 || in.role[0] != "orders_rw" {
		t.Fatalf("got %v as %v, want [7] as orders_rw", got, in.role)
	}
	var logged int
	err := w.platform.ReadTx(context.Background(), database.Platform(), func(ctx context.Context) error {
		return w.platform.Conn(ctx).QueryRow(ctx, `SELECT count(*) FROM platform.events`).Scan(&logged)
	})
	if err != nil || logged != 0 {
		t.Fatalf("got %d log rows (%v), want none", logged, err)
	}
}

// There is no log to replay for a type that is not retained: the worker
// refuses to start.
func TestEarliestNeedsARetainedType(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	var in inbox
	q := jobs.New(slog.New(slog.DiscardHandler), time.Now)
	bus := events.NewBus(q, nil, time.Now, "billing")
	bus.Subscribe(subscriber(w, "orders.replay", "earliest", &in))
	err := events.NewDispatcher(bus, w.platform, 100).EnsureCursors(context.Background())
	if err == nil || !strings.Contains(err.Error(), "not retained") {
		t.Fatalf("got %v, want start-up refused", err)
	}
}

// Switching a type from retained to direct mid-deploy loses nothing and
// delivers nothing twice: the new binary's dispatcher drains what the old
// one logged, and its own events go direct.
func TestAStopRetainingSwitchDrainsTheLog(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	var in inbox
	old := w.start(t, false, subscriber(w, "orders.switch", "now", &in))
	w.publish(t, old, 1, true) // logged
	next := w.startWith(t, false, true, subscriber(w, "orders.switch", "now", &in))
	w.publish(t, next, 2, true) // direct
	dispatchUntil(t, next, 1)
	testkit.Eventually(t, 30*time.Second, func() (bool, error) { return len(in.totals()) >= 2, nil })
	<-time.After(500 * time.Millisecond)
	if got := in.totals(); len(got) != 2 || got[0]+got[1] != 3 {
		t.Fatalf("got %v, want 1 and 2 once each", got)
	}
}
