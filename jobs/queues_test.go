package jobs_test

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/jobs"
)

type mail struct{}

func (mail) Kind() string { return "billing.send_invoice_email" }

type recalc struct{}

func (recalc) Kind() string { return "billing.recalculate" }

func noop[A jobs.Args](context.Context, auth.Principal, jobs.Job[A]) error { return nil }

func queue(t *testing.T) *jobs.Queue {
	t.Helper()
	q := jobs.New(slog.New(slog.DiscardHandler), time.Now)
	tx := database.NewTxManager(nil, nil, "billing_rw", false)
	jobs.Handle(q, jobs.HandlerOptions{Tx: tx, External: true, Queue: "external"}, noop[mail])
	jobs.Handle(q, jobs.HandlerOptions{Tx: tx}, noop[recalc])
	return q
}

func TestQueuesComeFromTheHandlers(t *testing.T) {
	t.Parallel()
	if got := queue(t).Queues(); !slices.Equal(got, []string{"default", "external"}) {
		t.Fatalf("Queues() = %v", got)
	}
}

func TestParseQueues(t *testing.T) {
	t.Parallel()
	q := queue(t)
	got, err := q.ParseQueues("default:10, external:4")
	if err != nil {
		t.Fatal(err)
	}
	if want := []jobs.QueueConfig{{Name: "default", MaxWorkers: 10}, {Name: "external", MaxWorkers: 4}}; !slices.Equal(got, want) {
		t.Fatalf("ParseQueues = %+v", got)
	}
	for spec, want := range map[string]string{
		"default":              "name:concurrency",
		"default:0":            "name:concurrency",
		"default:x":            "name:concurrency",
		":3":                   "name:concurrency",
		"default:2,default:3":  "listed twice",
		"defualt:10":           "has no handlers",
		"default:10,reports:2": "has no handlers",
	} {
		if _, err := q.ParseQueues(spec); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("ParseQueues(%q) = %v, want an error about %q", spec, err, want)
		}
	}
}

func TestExternalHandlersNeedTheirOwnQueue(t *testing.T) {
	t.Parallel()
	defer func() {
		if recover() == nil {
			t.Fatal("an external handler was registered on the default queue")
		}
	}()
	q := jobs.New(slog.New(slog.DiscardHandler), time.Now)
	jobs.Handle(q, jobs.HandlerOptions{Tx: database.NewTxManager(nil, nil, "billing_rw", false), External: true}, noop[mail])
}

// A platform queue is consumable before any handler uses it, so a new app's
// worker starts with the standard WORKER_QUEUES; a typo still fails.
func TestDeclaredQueuesNeedNoHandlers(t *testing.T) {
	t.Parallel()
	q := jobs.New(slog.New(slog.DiscardHandler), time.Now)
	if _, err := q.ParseQueues("default:2"); err != nil {
		t.Fatalf("the default queue with no handlers: %v", err)
	}
	if _, err := q.ParseQueues("events:2"); err == nil {
		t.Fatal("an undeclared queue with no handlers was accepted")
	}
	q.Declare("events")
	got, err := q.ParseQueues("default:2,events:3")
	if err != nil || !slices.Equal(got, []jobs.QueueConfig{{Name: "default", MaxWorkers: 2}, {Name: "events", MaxWorkers: 3}}) {
		t.Fatalf("after Declare: %+v, %v", got, err)
	}
	if _, err := q.ParseQueues("evnets:3"); err == nil {
		t.Fatal("a typo was accepted")
	}
}

// The driver gives River each kind's own timeout and rescues nothing
// sooner than the longest: both come from the handlers.
func TestTimeoutsComeFromTheHandlers(t *testing.T) {
	t.Parallel()
	q := jobs.New(slog.New(slog.DiscardHandler), time.Now)
	tx := database.NewTxManager(nil, nil, "billing_rw", false)
	if q.MaxTimeout() != 0 {
		t.Fatalf("no handlers: MaxTimeout = %s", q.MaxTimeout())
	}
	jobs.Handle(q, jobs.HandlerOptions{Tx: tx, External: true, Queue: "external", Timeout: 5 * time.Minute}, noop[mail])
	jobs.Handle(q, jobs.HandlerOptions{Tx: tx}, noop[recalc])
	if got := q.Timeout(mail{}.Kind()); got != 5*time.Minute {
		t.Errorf("Timeout(mail) = %s", got)
	}
	if got := q.Timeout(recalc{}.Kind()); got != time.Minute {
		t.Errorf("Timeout(recalc) = %s, want the one-minute default", got)
	}
	if got := q.MaxTimeout(); got != 5*time.Minute {
		t.Errorf("MaxTimeout = %s", got)
	}
}
