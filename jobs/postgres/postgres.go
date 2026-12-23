// Package postgres is the core queue driver: River, with one native River job
// kind per platform job kind, River's own retries, backoff, uniqueness and
// dead-letter states, and completion inside the handler's transaction.
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"github.com/omoleen/trellis/jobs"
	"github.com/omoleen/trellis/timeutil"
)

// args is the one Go type behind every kind. Kind comes from the field, so
// River stores and shows the platform kind ("billing.send_invoice_email").
// The message travels as the job's args; DedupKey drives River's uniqueness.
type args struct {
	kind     string
	Message  jobs.Message `json:"message"`
	DedupKey string       `json:"dedup_key" river:"unique"`
}

// wireArgs is how args are stored in river_job.args: the message as one
// JSON string, not a nested object. River keeps a GIN index on args, which
// indexes every key and value of a nested object: for an event's delivery
// (envelope, payload, lines) that was dozens of index entries per insert
// and most of the insert's cost. A string is one entry. Message (the
// nested form) is still read, for jobs enqueued by older binaries.
type wireArgs struct {
	M        string          `json:"m,omitempty"`
	Message  json.RawMessage `json:"message,omitempty"`
	DedupKey string          `json:"dedup_key,omitempty"`
}

func (a args) MarshalJSON() ([]byte, error) {
	m, err := json.Marshal(a.Message)
	if err != nil {
		return nil, err
	}
	return json.Marshal(wireArgs{M: string(m), DedupKey: a.DedupKey})
}

func (a *args) UnmarshalJSON(b []byte) error {
	var w wireArgs
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	a.DedupKey = w.DedupKey
	raw := []byte(w.M)
	if w.M == "" {
		raw = w.Message
	}
	return json.Unmarshal(raw, &a.Message)
}

func (a args) Kind() string { return a.kind }

type Driver struct {
	queue   *jobs.Queue
	pool    *pgxpool.Pool
	workers *river.Workers
	client  *river.Client[pgx.Tx]
	deliver jobs.Deliver
}

// clock decides whether a job's RunAt is in the future.
var clock timeutil.Clock = timeutil.System{}

// rescueMargin is how long past the longest handler timeout a job may stay
// running before River decides its worker died and runs it again.
const rescueMargin = 30 * time.Second

// New builds the driver for q, after every handler is registered; consume
// is false in the API binary (insert only).
func New(pool *pgxpool.Pool, q *jobs.Queue, queues []jobs.QueueConfig, consume bool) (*Driver, error) {
	d := &Driver{pool: pool, queue: q}
	kinds := q.Kinds()
	longest := q.MaxTimeout()
	if longest == 0 {
		longest = time.Minute // an insert-only client: no handler, River's default
	}
	cfg := &river.Config{
		Schema:     "river",
		JobTimeout: longest, // workers report their own (worker.Timeout); this is the fallback
		// With a backlog, a queue fetches at most MaxWorkers jobs per
		// cooldown. River's 100ms capped a 16-worker queue near 160 jobs/s
		// whatever the database could do (BenchmarkJobThroughput: ~140/s at
		// 100ms, ~500/s at 20ms, ~900/s at 10ms). 20ms is at most 50 fetches/s per queue per
		// replica, and only while there is work; an idle queue waits on
		// LISTEN and the poll interval.
		FetchCooldown: 5 * time.Millisecond,
		// A job still running this long belongs to a worker that died (J2):
		// River runs it again. Each worker also reports its handler's own
		// timeout (worker.Timeout), and River rescues no job sooner than that,
		// so a slow job never runs twice at once.
		RescueStuckJobsAfter: longest + rescueMargin,
	}
	// An insert-only client has no workers: River would otherwise refuse any
	// kind missing from them. jobs.Enqueue already refuses kinds without a
	// handler, for every driver.
	if consume {
		d.workers = river.NewWorkers()
		for _, k := range kinds {
			river.AddWorkerArgs(d.workers, args{kind: k}, &worker{d: d})
		}
		cfg.Workers = d.workers
		cfg.Queues = map[string]river.QueueConfig{}
		for _, q := range queues {
			cfg.Queues[q.Name] = river.QueueConfig{MaxWorkers: q.MaxWorkers}
		}
	}
	c, err := river.NewClient(riverpgxv5.New(pool), cfg)
	if err != nil {
		return nil, fmt.Errorf("river client: %w", err)
	}
	d.client = c
	return d, nil
}

func (d *Driver) InsertTx(ctx context.Context, tx pgx.Tx, msgs []jobs.Message) error {
	for _, m := range msgs {
		opts := &river.InsertOpts{Queue: m.Queue, MaxAttempts: m.MaxAttempts}
		// River makes any job with a ScheduledAt "scheduled", and its
		// scheduler only makes those available every 5s: a job for now must
		// not have one, or it waits up to 5s before any worker sees it.
		if m.RunAt.After(clock.Now()) {
			opts.ScheduledAt = m.RunAt
		}
		if m.DedupKey != "" {
			opts.UniqueOpts = river.UniqueOpts{ByArgs: true}
		}
		if _, err := d.client.InsertTx(ctx, tx, args{kind: m.Kind, Message: m, DedupKey: m.DedupKey}, opts); err != nil {
			return fmt.Errorf("insert %s: %w", m.Kind, err)
		}
	}
	return nil
}

func (d *Driver) Run(_ []jobs.QueueConfig, deliver jobs.Deliver) error {
	d.deliver = deliver
	if err := d.client.Start(context.Background()); err != nil {
		return err
	}
	<-d.client.Stopped()
	return nil
}

func (d *Driver) Stop(ctx context.Context) error {
	if err := d.client.Stop(ctx); err != nil { // soft: finish running jobs
		return errors.Join(err, d.client.StopAndCancel(context.WithoutCancel(ctx)))
	}
	return nil
}

type worker struct {
	river.WorkerDefaults[args]
	d *Driver
}

// Timeout is the handler's own (jobs.HandlerOptions.Timeout), never River's
// one-minute default: River cancels the job at it and rescues an abandoned
// job only after it.
func (w *worker) Timeout(job *river.Job[args]) time.Duration {
	return w.d.queue.Timeout(job.Kind)
}

func (w *worker) Work(ctx context.Context, job *river.Job[args]) error {
	m := job.Args.Message
	m.Attempt = job.Attempt
	done := func(ctx context.Context, tx pgx.Tx) (bool, error) {
		_, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
		return err == nil, err
	}
	err := w.d.deliver(ctx, m, done)
	var cancel *jobs.CancelError
	if errors.As(err, &cancel) {
		return river.JobCancel(cancel.Err)
	}
	return err
}
