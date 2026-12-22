//go:build integration

package housekeeping_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/housekeeping"
	"github.com/omoleen/trellis/jobs"
	"github.com/omoleen/trellis/jobs/memory"
	"github.com/omoleen/trellis/testkit"
)

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

// The jobs as the scheduler runs them: through a queue, as platform jobs.
// Not parallel: it sets the process's meter provider.
func TestTheJobsRunAndRecordMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	e := setup(t)
	stale := e.event(t, "a", 40)
	e.exec(t, `INSERT INTO platform.event_cursors (subscriber, event_type, txid, position) VALUES ('orders.behind', 'a', '0', 0)`)
	e.exec(t, `UPDATE platform.events SET created_at = now() - interval '3 hours' WHERE position = $1`, stale)

	var logs syncBuf
	q := jobs.New(slog.New(slog.DiscardHandler), time.Now)
	periodic := housekeeping.Register(q, e.platform, housekeeping.Options{}, slog.New(slog.NewTextHandler(&logs, nil)))
	d := memory.New()
	q.Attach(d)
	go func() { _ = d.Run([]jobs.QueueConfig{{Name: jobs.DefaultQueue, MaxWorkers: 2}}, q.Deliver) }()
	defer func() { _ = d.Stop(context.Background()) }()

	by := auth.System("scheduler", uuid.Nil, uuid.Nil)
	for _, p := range periodic {
		if err := e.platform.WithinTx(context.Background(), database.Platform(), func(ctx context.Context) error {
			return jobs.Enqueue(ctx, q, by, p.Args(time.Now()), jobs.EnqueueOptions{})
		}); err != nil {
			t.Fatal(err)
		}
	}
	testkit.Eventually(t, 10*time.Second, func() (bool, error) {
		return strings.Contains(logs.String(), "event subscriber is behind") && strings.Contains(logs.String(), "orders.behind"), nil
	})
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	var lag int64 = -1
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "trellis.events.subscriber.lag" {
				continue
			}
			for _, dp := range m.Data.(metricdata.Gauge[int64]).DataPoints {
				if v, ok := dp.Attributes.Value("subscriber"); ok && v.AsString() == "orders.behind" {
					lag = dp.Value
				}
			}
		}
	}
	if lag < 3*3600-60 {
		t.Fatalf("recorded lag %d s for orders.behind, want about 3 hours", lag)
	}
	// The stale event is still owed to orders.behind: retention keeps it.
	if got := e.remaining(t); len(got) != 1 {
		t.Fatalf("retention deleted an event a subscriber still needs: %v", got)
	}
}
