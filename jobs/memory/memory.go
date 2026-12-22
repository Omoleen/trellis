// Package memory is the in-process queue driver: tests and single-process
// local runs only (B3, R5). It keeps the guarantees of the postgres driver
// within one process: jobs exist only once their transaction commits,
// completion commits with the handler's transaction, dedup keys, delays,
// per-queue workers, retries and cancellation.
package memory

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/jobs"
)

var _ jobs.Driver = (*Driver)(nil)

// Backoff is the wait before attempt n+1; short, for tests.
var Backoff = func(attempt int) time.Duration { return time.Duration(attempt*attempt) * 10 * time.Millisecond }

type Driver struct {
	mu      sync.Mutex
	queues  map[string]chan jobs.Message // created on first use, so inserts before Run wait
	seen    map[string]bool              // dedup keys ever inserted
	done    map[string]bool              // completed message IDs
	stop    chan struct{}
	stopped bool
	wg      sync.WaitGroup
	running sync.WaitGroup
}

func New() *Driver {
	return &Driver{queues: map[string]chan jobs.Message{}, seen: map[string]bool{}, done: map[string]bool{}, stop: make(chan struct{})}
}

func (d *Driver) queue(name string) chan jobs.Message {
	d.mu.Lock()
	defer d.mu.Unlock()
	q, ok := d.queues[name]
	if !ok {
		q = make(chan jobs.Message, 10_000)
		d.queues[name] = q
	}
	return q
}

// InsertTx makes the messages available once the transaction in ctx commits.
func (d *Driver) InsertTx(ctx context.Context, _ pgx.Tx, msgs []jobs.Message) error {
	return database.AfterCommit(ctx, func(context.Context) {
		for _, m := range msgs {
			d.mu.Lock()
			dup := m.DedupKey != "" && d.seen[m.DedupKey]
			if m.DedupKey != "" {
				d.seen[m.DedupKey] = true
			}
			d.mu.Unlock()
			if !dup {
				d.schedule(m, time.Until(m.RunAt))
			}
		}
	})
}

func (d *Driver) schedule(m jobs.Message, after time.Duration) {
	q := d.queue(m.Queue)
	if after <= 0 {
		q <- m
		return
	}
	time.AfterFunc(after, func() { q <- m })
}

// Run starts MaxWorkers goroutines per queue it is given; other queues'
// jobs wait, as on any driver.
func (d *Driver) Run(queues []jobs.QueueConfig, deliver jobs.Deliver) error {
	for _, qc := range queues {
		q := d.queue(qc.Name)
		for range qc.MaxWorkers {
			d.wg.Go(func() { d.work(q, deliver) })
		}
	}
	<-d.stop
	d.wg.Wait()
	return nil
}

func (d *Driver) work(q chan jobs.Message, deliver jobs.Deliver) {
	for {
		select {
		case <-d.stop:
			return
		case m := <-q:
			d.running.Add(1)
			d.attempt(m, deliver)
			d.running.Done()
		}
	}
}

func (d *Driver) attempt(m jobs.Message, deliver jobs.Deliver) {
	m.Attempt++
	completer := func(ctx context.Context, _ pgx.Tx) (bool, error) {
		d.mu.Lock()
		fresh := !d.done[m.ID.String()]
		d.mu.Unlock()
		if !fresh {
			return false, nil
		}
		// Completion commits with the handler's transaction: on rollback the
		// message is not done and is retried.
		return true, database.AfterCommit(ctx, func(context.Context) {
			d.mu.Lock()
			d.done[m.ID.String()] = true
			d.mu.Unlock()
		})
	}
	err := deliver(context.Background(), m, completer)
	var cancel *jobs.CancelError
	switch {
	case err == nil, errors.As(err, &cancel):
		return
	case m.Attempt >= m.MaxAttempts:
		return // discarded, like River's discarded state
	}
	d.mu.Lock()
	stopped := d.stopped
	d.mu.Unlock()
	if !stopped {
		d.schedule(m, Backoff(m.Attempt))
	}
}

// Stop stops taking jobs and waits for running ones within ctx.
func (d *Driver) Stop(ctx context.Context) error {
	d.mu.Lock()
	if !d.stopped {
		d.stopped = true
		close(d.stop)
	}
	d.mu.Unlock()
	done := make(chan struct{})
	go func() { d.running.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
