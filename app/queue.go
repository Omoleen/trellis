package app

import (
	"context"

	"github.com/omoleen/trellis/jobs"
)

// QueueRunner consumes jobs with whichever driver QUEUE_BACKEND selected.
type QueueRunner struct {
	driver jobs.Driver
	queues []jobs.QueueConfig
	queue  *jobs.Queue
}

func NewQueueRunner(driver jobs.Driver, queues []jobs.QueueConfig, queue *jobs.Queue) *QueueRunner {
	return &QueueRunner{driver: driver, queues: queues, queue: queue}
}

func (r *QueueRunner) Name() string { return "queue" }

func (r *QueueRunner) Start() error { return r.driver.Run(r.queues, r.queue.Deliver) }

// Stop stops fetching, lets running jobs finish within ctx, then cancels the
// rest. Cancelled jobs are retried, never dead-lettered (J6).
func (r *QueueRunner) Stop(ctx context.Context) error { return r.driver.Stop(ctx) }
