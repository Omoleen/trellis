// Package housekeeping holds the platform's own periodic jobs (§7.6):
// retention of platform tables and queue and event health.
package housekeeping

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/jobs"
)

type Options struct {
	EventRetention       time.Duration // default 30 days; and never before every cursor has passed
	IdempotencyRetention time.Duration // default 24h
	InstanceRetention    time.Duration // rows silent this long are deleted; default 1h
	LagAlert             time.Duration // a subscriber this far behind is logged as an error; default 1h
}

func (o *Options) defaults() {
	if o.EventRetention <= 0 {
		o.EventRetention = 30 * 24 * time.Hour
	}
	if o.IdempotencyRetention <= 0 {
		o.IdempotencyRetention = 24 * time.Hour
	}
	if o.InstanceRetention <= 0 {
		o.InstanceRetention = time.Hour
	}
	if o.LagAlert <= 0 {
		o.LagAlert = time.Hour
	}
}

type retention struct{}

func (retention) Kind() string { return "platform.retention" }

type queueHealth struct{}

func (queueHealth) Kind() string { return "platform.queue_health" }

// Register adds the platform's handlers to q and returns their schedules,
// for the scheduler. platform is the platform_rw manager.
func Register(q *jobs.Queue, platform *database.TxManager, opts Options, logger *slog.Logger) []jobs.Periodic {
	opts.defaults()
	instruments := newInstruments()
	jobs.Handle(q, jobs.HandlerOptions{Tx: platform, Timeout: 10 * time.Minute}, func(ctx context.Context, _ auth.Principal, _ jobs.Job[retention]) error {
		_, err := Retain(ctx, platform, opts)
		return err
	})
	jobs.Handle(q, jobs.HandlerOptions{Tx: platform}, func(ctx context.Context, _ auth.Principal, _ jobs.Job[queueHealth]) error {
		r, err := Health(ctx, platform)
		if err != nil {
			return err
		}
		instruments.record(ctx, r)
		for _, s := range r.Subscribers {
			if s.Lag > opts.LagAlert {
				logger.ErrorContext(ctx, "event subscriber is behind", "subscriber", s.Name, "lag", s.Lag)
			}
		}
		return nil
	})
	return []jobs.Periodic{
		{Name: "platform.retention", Every: time.Hour, Args: func(time.Time) jobs.Args { return retention{} }},
		{Name: "platform.queue_health", Every: time.Minute, Args: func(time.Time) jobs.Args { return queueHealth{} }},
	}
}

// Retained is what one retention run deleted.
type Retained struct{ Events, Idempotency, Instances int64 }

// Retain deletes, in batches, events past retention that every cursor has
// passed, idempotency rows past retention, and long-silent instances.
// Inside a platform job the transaction is already open; outside one, Retain
// opens its own.
func Retain(ctx context.Context, platform *database.TxManager, opts Options) (Retained, error) {
	opts.defaults()
	var out Retained
	err := platform.WithinTx(ctx, database.Platform(), func(ctx context.Context) error {
		conn := platform.Conn(ctx)
		for {
			tag, err := conn.Exec(ctx, `
				DELETE FROM platform.events e WHERE e.position IN (
					SELECT position FROM platform.events ev
					WHERE ev.created_at < now() - make_interval(secs => $1)
					  AND NOT EXISTS (
						SELECT 1 FROM platform.event_cursors c
						WHERE c.event_type = ev.event_type AND (ev.txid, ev.position) > (c.txid, c.position))
					LIMIT 5000)`, opts.EventRetention.Seconds())
			if err != nil {
				return fmt.Errorf("events: %w", err)
			}
			out.Events += tag.RowsAffected()
			if tag.RowsAffected() < 5000 {
				break
			}
		}
		tag, err := conn.Exec(ctx, `DELETE FROM platform.idempotency WHERE created_at < now() - make_interval(secs => $1)`,
			opts.IdempotencyRetention.Seconds())
		if err != nil {
			return fmt.Errorf("idempotency: %w", err)
		}
		out.Idempotency = tag.RowsAffected()
		tag, err = conn.Exec(ctx, `DELETE FROM platform.instances WHERE heartbeat_at < now() - make_interval(secs => $1)`,
			opts.InstanceRetention.Seconds())
		if err != nil {
			return fmt.Errorf("instances: %w", err)
		}
		out.Instances = tag.RowsAffected()
		return nil
	})
	return out, err
}

type SubscriberHealth struct {
	Name    string
	Pending int64         // events after its cursor
	Lag     time.Duration // age of its oldest undelivered event; 0 when caught up
}

type QueueHealth struct {
	Queue     string
	Available int64         // waiting to run
	OldestAge time.Duration // of the oldest waiting job
}

type DeadJobs struct {
	Kind, State string // cancelled or discarded
	Count       int64  // finalized in the last hour
}

type Report struct {
	Subscribers []SubscriberHealth
	Queues      []QueueHealth
	Dead        []DeadJobs
}

// Health reads subscriber lag, queue depth and recent dead jobs.
func Health(ctx context.Context, platform *database.TxManager) (Report, error) {
	var r Report
	err := platform.ReadTx(ctx, database.Platform(), func(ctx context.Context) error {
		conn := platform.Conn(ctx)
		rows, err := conn.Query(ctx, `
			SELECT c.subscriber, count(e.position),
			       COALESCE(EXTRACT(EPOCH FROM now() - min(e.created_at)), 0)
			FROM platform.event_cursors c
			LEFT JOIN platform.events e ON e.event_type = c.event_type AND (e.txid, e.position) > (c.txid, c.position)
			GROUP BY c.subscriber ORDER BY c.subscriber`)
		if err != nil {
			return err
		}
		for rows.Next() {
			var s SubscriberHealth
			var lag float64
			if err := rows.Scan(&s.Name, &s.Pending, &lag); err != nil {
				rows.Close()
				return err
			}
			s.Lag = time.Duration(lag * float64(time.Second))
			r.Subscribers = append(r.Subscribers, s)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		rows, err = conn.Query(ctx, `
			SELECT queue, count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(scheduled_at)), 0)
			FROM river.river_job WHERE state = 'available' GROUP BY queue ORDER BY queue`)
		if err != nil {
			return err
		}
		for rows.Next() {
			var q QueueHealth
			var age float64
			if err := rows.Scan(&q.Queue, &q.Available, &age); err != nil {
				rows.Close()
				return err
			}
			q.OldestAge = time.Duration(age * float64(time.Second))
			r.Queues = append(r.Queues, q)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		rows, err = conn.Query(ctx, `
			SELECT kind, state::text, count(*) FROM river.river_job
			WHERE state IN ('cancelled', 'discarded') AND finalized_at > now() - interval '1 hour'
			GROUP BY kind, state ORDER BY kind, state`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var d DeadJobs
			if err := rows.Scan(&d.Kind, &d.State, &d.Count); err != nil {
				return err
			}
			r.Dead = append(r.Dead, d)
		}
		return rows.Err()
	})
	return r, err
}

type instruments struct {
	lag, pending, depth, age, dead metric.Int64Gauge
}

func newInstruments() instruments {
	m := otel.Meter("github.com/omoleen/trellis/housekeeping")
	gauge := func(name, unit, desc string) metric.Int64Gauge {
		g, _ := m.Int64Gauge(name, metric.WithUnit(unit), metric.WithDescription(desc)) // a no-op gauge on error
		return g
	}
	return instruments{
		lag:     gauge("trellis.events.subscriber.lag", "s", "age of the oldest event a subscriber has not received"),
		pending: gauge("trellis.events.subscriber.pending", "{event}", "events after a subscriber's cursor"),
		depth:   gauge("trellis.queue.available", "{job}", "jobs waiting to run"),
		age:     gauge("trellis.queue.oldest_age", "s", "age of the oldest waiting job"),
		dead:    gauge("trellis.jobs.dead", "{job}", "jobs cancelled or discarded in the last hour"),
	}
}

func (i instruments) record(ctx context.Context, r Report) {
	for _, s := range r.Subscribers {
		at := metric.WithAttributes(attribute.String("subscriber", s.Name))
		i.lag.Record(ctx, int64(s.Lag.Seconds()), at)
		i.pending.Record(ctx, s.Pending, at)
	}
	for _, q := range r.Queues {
		at := metric.WithAttributes(attribute.String("queue", q.Queue))
		i.depth.Record(ctx, q.Available, at)
		i.age.Record(ctx, int64(q.OldestAge.Seconds()), at)
	}
	for _, d := range r.Dead {
		i.dead.Record(ctx, d.Count, metric.WithAttributes(attribute.String("kind", d.Kind), attribute.String("state", d.State)))
	}
}
