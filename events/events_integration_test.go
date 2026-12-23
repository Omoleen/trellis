//go:build integration

package events_test

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/events"
	"github.com/omoleen/trellis/jobs"
	"github.com/omoleen/trellis/jobs/jobstest"
	"github.com/omoleen/trellis/jobs/postgres"
	"github.com/omoleen/trellis/migrate"
	"github.com/omoleen/trellis/migrations"
	"github.com/omoleen/trellis/testkit"
)

const ordersFixture = `
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'orders_rw') THEN CREATE ROLE orders_rw NOLOGIN; END IF;
END $$;
GRANT orders_rw TO app_rw;
GRANT platform_client TO orders_rw;`

var pg *testkit.Postgres

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	pg, err = testkit.StartPostgres(ctx, testkit.PostgresOptions{
		Image: "postgres:17", TemplateKey: "events-v1",
		Migrate: func(ctx context.Context, ownerURL string) error {
			db, err := sql.Open("pgx", ownerURL)
			if err != nil {
				return err
			}
			defer db.Close()
			if err := migrate.Up(ctx, db, migrations.FS); err != nil {
				return err
			}
			_, err = db.ExecContext(ctx, jobstest.Fixture+ordersFixture)
			return err
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	code := m.Run()
	if err := pg.Terminate(ctx); err != nil {
		log.Print(err)
	}
	os.Exit(code)
}

type InvoiceCreatedV1 struct {
	InvoiceID  uuid.UUID `json:"invoice_id"`
	TotalCents int64     `json:"total_cents"`
}

func (InvoiceCreatedV1) EventType() string  { return "billing.invoice.created" }
func (InvoiceCreatedV1) SchemaVersion() int { return 1 }

type world struct {
	db                        string // app_rw URL
	owner                     string // app_owner URL: fault injection
	billing, orders, platform *database.TxManager
	tenant                    uuid.UUID
	by                        auth.Principal
}

func newWorld(t *testing.T) world {
	t.Helper()
	db := pg.DB(t)
	url := db.AppURL
	pool, err := database.NewPool(context.Background(), url, "events-test", 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	tenant := uuid.New()
	return world{
		db:       url,
		owner:    db.OwnerURL,
		billing:  database.NewTxManager(pool, nil, "billing_rw", false),
		orders:   database.NewTxManager(pool, nil, "orders_rw", false),
		platform: database.NewTxManager(pool, nil, "platform_rw", false),
		tenant:   tenant,
		by:       auth.Principal{ActorID: uuid.New(), TenantID: tenant, Kind: auth.KindUser},
	}
}

// binary is one process's view: a queue, a bus with its subscribers, a
// driver. Two binaries over one database model a rolling deploy.
type binary struct {
	bus        *events.Bus
	queue      *jobs.Queue
	dispatcher *events.Dispatcher
}

// start is a binary whose bus retains the test's event type: these tests
// are about the event log and its dispatcher. startWith chooses.
func (w world) start(t *testing.T, consume bool, subs ...events.Subscription) binary {
	t.Helper()
	return w.startWith(t, true, consume, subs...)
}

func (w world) startWith(t *testing.T, retain, consume bool, subs ...events.Subscription) binary {
	t.Helper()
	pool, err := database.NewPool(context.Background(), w.db, "events-binary", 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	q := jobs.New(slog.New(slog.DiscardHandler), time.Now)
	bus := events.NewBus(q, pool, time.Now, "billing")
	if retain {
		bus.Retain(InvoiceCreatedV1{}.EventType())
	}
	for _, s := range subs {
		bus.Subscribe(s)
	}
	d, err := postgres.New(pool, q, []jobs.QueueConfig{{Name: "events", MaxWorkers: 4}}, consume)
	if err != nil {
		t.Fatal(err)
	}
	q.Attach(d)
	if consume {
		done := make(chan error, 1)
		go func() { done <- d.Run(nil, q.Deliver) }()
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = d.Stop(ctx)
			<-done
		})
	}
	disp := events.NewDispatcher(bus, w.platform, 100)
	if err := disp.EnsureCursors(context.Background()); err != nil {
		t.Fatal(err)
	}
	return binary{bus: bus, queue: q, dispatcher: disp}
}

func (w world) publish(t *testing.T, b binary, total int64, commit bool) {
	t.Helper()
	errRollback := errors.New("roll back")
	err := w.billing.WithinTx(context.Background(), database.Tenant(w.tenant), func(ctx context.Context) error {
		if err := events.Publish(ctx, b.bus, w.by, uuid.New(), 1, InvoiceCreatedV1{InvoiceID: uuid.New(), TotalCents: total}); err != nil {
			return err
		}
		if !commit {
			return errRollback
		}
		return nil
	})
	if (commit && err != nil) || (!commit && !errors.Is(err, errRollback)) {
		t.Fatalf("publish: %v", err)
	}
}

type inbox struct {
	mu   sync.Mutex
	got  []int64
	role []string
}

func (in *inbox) totals() []int64 {
	in.mu.Lock()
	defer in.mu.Unlock()
	return append([]int64(nil), in.got...)
}

func subscriber(w world, name, from string, in *inbox) events.Subscription {
	return events.Subscription{
		EventType: "billing.invoice.created", Name: name, Tx: w.orders, From: from,
		Handle: func(ctx context.Context, p auth.Principal, e events.Envelope) error {
			ev, err := events.Decode[InvoiceCreatedV1](e)
			if err != nil {
				return err
			}
			var role string
			if err := w.orders.Conn(ctx).QueryRow(ctx, `SELECT current_user`).Scan(&role); err != nil {
				return err
			}
			if tenant, ok := database.CurrentTenant(ctx); !ok || tenant != w.tenant || p.TenantID != w.tenant {
				return errors.New("delivered outside the event's tenant")
			}
			in.mu.Lock()
			in.got = append(in.got, ev.TotalCents)
			in.role = append(in.role, role)
			in.mu.Unlock()
			return nil
		},
	}
}

func dispatch(t *testing.T, b binary) int {
	t.Helper()
	n, err := b.dispatcher.DispatchOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// dispatchUntil dispatches until want deliveries have been created. A pass
// may create fewer: the dispatcher waits for every older transaction on the
// server to finish (§7.5), and other tests share the server.
func dispatchUntil(t *testing.T, b binary, want int) {
	t.Helper()
	total := 0
	testkit.Eventually(t, 30*time.Second, func() (bool, error) {
		total += dispatch(t, b)
		return total >= want, nil
	})
	if total != want {
		t.Fatalf("dispatched %d deliveries, want %d", total, want)
	}
	if n := dispatch(t, b); n != 0 {
		t.Fatalf("a further pass created %d deliveries, want none", n)
	}
}

func TestPublishedEventsReachSubscribersOnceAsTheirRole(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	var in inbox
	b := w.start(t, true, subscriber(w, "orders.on_invoice_created", "now", &in))
	w.publish(t, b, 100, true)
	w.publish(t, b, 200, true)
	w.publish(t, b, 999, false) // rolled back
	dispatchUntil(t, b, 2)      // the rolled-back event is not in the log
	testkit.Eventually(t, 30*time.Second, func() (bool, error) { return len(in.totals()) == 2, nil })
	got := in.totals()
	if !(len(got) == 2 && ((got[0] == 100 && got[1] == 200) || (got[0] == 200 && got[1] == 100))) {
		t.Fatalf("delivered %v, want 100 and 200 once each", got)
	}
	for _, r := range in.role {
		if r != "orders_rw" {
			t.Fatalf("subscriber ran as %s, want orders_rw", r)
		}
	}
}

func TestASubscriberAddedByNewerCodeGetsEventsPublishedByOlderCode(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	old := w.start(t, false) // knows no subscribers
	w.publish(t, old, 100, true)
	var earliest, now inbox
	next := w.start(t, true,
		subscriber(w, "orders.replay", "earliest", &earliest),
		subscriber(w, "orders.live", "now", &now))
	w.publish(t, next, 200, true)
	testkit.Eventually(t, 30*time.Second, func() (bool, error) {
		dispatch(t, next)
		return len(earliest.totals()) == 2 && slices.Contains(now.totals(), 200), nil
	})
	// "now" never misses an event after it started; it may also get one from
	// just before, if another transaction on the server was still running.
	if got := now.totals(); len(got) > 2 || len(got) != len(slices.Compact(slices.Sorted(slices.Values(got)))) {
		t.Fatalf(`"now" subscriber got %v`, got)
	}
	if got := earliest.totals(); !slices.Contains(got, 100) || !slices.Contains(got, 200) {
		t.Fatalf(`"earliest" subscriber got %v, want both events`, got)
	}
}

func TestASlowTransactionsEventIsNotSkipped(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	var in inbox
	b := w.start(t, true, subscriber(w, "orders.slow", "now", &in))
	w.publish(t, b, 100, true)

	// A transaction takes a log position, then waits while a later one commits.
	slowStarted, release, slowDone := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		slowDone <- w.billing.WithinTx(context.Background(), database.Tenant(w.tenant), func(ctx context.Context) error {
			if err := events.Publish(ctx, b.bus, w.by, uuid.New(), 1, InvoiceCreatedV1{TotalCents: 150}); err != nil {
				return err
			}
			close(slowStarted)
			<-release
			return nil
		})
	}()
	<-slowStarted
	w.publish(t, b, 200, true)
	// While it is open, nothing at or after its position may be delivered.
	if n := dispatch(t, b); n > 1 {
		t.Fatalf("while the slow transaction is open: dispatched %d, want at most the one event before it", n)
	}
	close(release)
	if err := <-slowDone; err != nil {
		t.Fatal(err)
	}
	testkit.Eventually(t, 30*time.Second, func() (bool, error) {
		dispatch(t, b)
		return len(in.totals()) == 3, nil
	})
}

func TestConcurrentDispatchersNeverDoubleADelivery(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	var in inbox
	sub := subscriber(w, "orders.concurrent", "now", &in)
	a := w.start(t, true, sub)
	b := w.start(t, false, sub) // a second replica's dispatcher
	for i := range 20 {
		w.publish(t, a, int64(i), true)
	}
	var wg sync.WaitGroup
	for _, d := range []binary{a, b, a, b} {
		wg.Go(func() { _, _ = d.dispatcher.DispatchOnce(context.Background()) })
	}
	wg.Wait()
	testkit.Eventually(t, 30*time.Second, func() (bool, error) { // whatever a locked-out dispatcher skipped
		dispatch(t, a)
		return len(in.totals()) >= 20, nil
	})
	testkit.Eventually(t, 30*time.Second, func() (bool, error) { return len(in.totals()) >= 20, nil })
	seen := map[int64]int{}
	for _, v := range in.totals() {
		seen[v]++
	}
	for v, n := range seen {
		if n != 1 {
			t.Fatalf("event %d delivered %d times", v, n)
		}
	}
	if len(seen) != 20 {
		t.Fatalf("%d distinct events delivered, want 20", len(seen))
	}
}

func TestOneSubscribersFailureDoesNotBlockAnother(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	var good inbox
	broken := events.Subscription{EventType: "billing.invoice.created", Name: "orders.broken", Tx: w.orders,
		Handle: func(context.Context, auth.Principal, events.Envelope) error { return errors.New("always fails") }}
	b := w.start(t, true, broken, subscriber(w, "orders.good", "now", &good))
	w.publish(t, b, 100, true)
	dispatchUntil(t, b, 2) // one delivery per subscriber
	testkit.Eventually(t, 30*time.Second, func() (bool, error) { return len(good.totals()) == 1, nil })
}

func TestPublishGuards(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	b := w.start(t, false)
	if err := events.Publish(context.Background(), b.bus, w.by, uuid.New(), 1, InvoiceCreatedV1{}); err == nil ||
		!strings.Contains(err.Error(), "outside a transaction") {
		t.Fatalf("outside a transaction: %v (J7)", err)
	}
	err := w.billing.WithinTx(context.Background(), database.Tenant(w.tenant), func(ctx context.Context) error {
		other := auth.Principal{ActorID: uuid.New(), TenantID: uuid.New()}
		return events.Publish(ctx, b.bus, other, uuid.New(), 1, InvoiceCreatedV1{})
	})
	if err == nil {
		t.Fatal("published an event for another tenant")
	}
}

func TestDuplicateSubscriberNamesAreRefused(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	var in inbox
	defer func() {
		if recover() == nil {
			t.Fatal("two subscribers with one name were registered")
		}
	}()
	w.start(t, false, subscriber(w, "orders.same", "now", &in), subscriber(w, "orders.same", "now", &in))
}
