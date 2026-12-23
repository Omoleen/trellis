package events_test

import (
	"log/slog"
	"testing"
	"time"

	"github.com/omoleen/trellis/events"
	"github.com/omoleen/trellis/jobs"
)

// The bus owns the delivery queue: a worker may consume it before the app
// has any subscription.
func TestTheBusDeclaresItsDeliveryQueue(t *testing.T) {
	t.Parallel()
	q := jobs.New(slog.New(slog.DiscardHandler), time.Now)
	events.NewBus(q, nil, time.Now, "test")
	if _, err := q.ParseQueues(events.DeliveryQueue + ":4"); err != nil {
		t.Fatal(err)
	}
}
