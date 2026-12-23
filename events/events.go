package events

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/jobs"
	"github.com/omoleen/trellis/observability"
)

// Envelope is the one event format, used in-process and on any broker.
type Envelope struct {
	EventID          uuid.UUID       `json:"event_id"`
	EventType        string          `json:"event_type"`
	SchemaVersion    int             `json:"schema_version"`
	AggregateID      uuid.UUID       `json:"aggregate_id"`
	AggregateVersion int64           `json:"aggregate_version"`
	TenantID         uuid.UUID       `json:"tenant_id"`
	ActorID          uuid.UUID       `json:"actor_id"`
	Producer         string          `json:"producer"`
	OccurredAt       time.Time       `json:"occurred_at"`
	CorrelationID    string          `json:"correlation_id,omitempty"`
	Traceparent      string          `json:"traceparent,omitempty"`
	Payload          json.RawMessage `json:"payload"`
}

// Payload is a typed event body; its type and version are part of the type.
type Payload interface {
	EventType() string
	SchemaVersion() int
}

// Delivery carries one event to one subscriber. Each subscriber is its own
// job kind, so each is retried, cancelled and monitored on its own.
type Delivery struct {
	Subscriber string   `json:"subscriber"`
	Event      Envelope `json:"event"`
}

func (d Delivery) Kind() string { return "events.delivery." + d.Subscriber }

// Subscription is one handler for one event type. Name never changes.
type Subscription struct {
	EventType   string
	Name        string
	Tx          *database.TxManager // the subscribing domain's manager (§3.1)
	Permissions []string
	From        string // where a new subscriber starts: "now" (default) or "earliest"
	Queue       string // the delivery jobs' queue; default "events"
	Handle      func(ctx context.Context, p auth.Principal, e Envelope) error
}

type Bus struct {
	queue    *jobs.Queue
	now      func() time.Time
	producer string
	subs     []Subscription
	names    map[string]bool
	notify   notifier

	// The subscriptions' cursors exist before this binary's first event
	// commits (cursorsMu, cursorsReady): a subscription starts at "now",
	// so an event committed before its cursor existed would never be
	// delivered. Workers create them too; whichever runs first wins.
	pool         *pgxpool.Pool
	cursorsMu    sync.Mutex
	cursorsReady bool
}

// notifier wakes dispatchers after a publishing transaction commits, with
// at most one NOTIFY in flight per process: wake-ups that arrive meanwhile
// are folded into the next. NOTIFY is not sent inside the publishing
// transaction: Postgres serializes the commits of notifying transactions
// on one database-wide lock, which capped write throughput. A lost wake-up
// only delays delivery: dispatchers also poll.
// notifyGather bounds what gathering adds to an event's delivery.
const notifyGather = 10 * time.Millisecond

type notifier struct {
	pool        *pgxpool.Pool
	busy, again atomic.Bool
}

// wake runs after a publishing transaction commits. It never waits for the
// NOTIFY: the request that published has nothing more to do with it.
func (n *notifier) wake(ctx context.Context) {
	if n.pool == nil {
		return
	}
	n.again.Store(true)
	if n.busy.CompareAndSwap(false, true) {
		go n.send(context.WithoutCancel(ctx))
	}
}

// send notifies until no wake-up is pending; only one runs at a time. It
// first waits notifyGather, so a burst of commits costs one NOTIFY: each one
// is a transaction of its own and takes Postgres's notification lock.
func (n *notifier) send(ctx context.Context) {
	for {
		for n.again.Swap(false) {
			<-time.After(notifyGather)                                         // the sender's own goroutine; no request waits on it
			n.again.Store(false)                                               // wake-ups during the wait are covered by this NOTIFY
			_, _ = n.pool.Exec(ctx, `SELECT pg_notify('platform_events', '')`) // best effort: dispatchers poll too
		}
		n.busy.Store(false)
		// A wake-up between the last Swap and releasing busy found busy set
		// and left its work here: take it back unless another sender has.
		if !n.again.Load() || !n.busy.CompareAndSwap(false, true) {
			return
		}
	}
}

// DeliveryQueue is the delivery jobs' queue when a subscription names none.
const DeliveryQueue = "events"

// NewBus builds the bus. pool sends the after-commit wake-ups to
// dispatchers; nil sends none (dispatchers then find events by polling).
func NewBus(q *jobs.Queue, pool *pgxpool.Pool, now func() time.Time, producer string) *Bus {
	q.Declare(DeliveryQueue)
	b := &Bus{queue: q, now: now, producer: producer, names: map[string]bool{}, notify: notifier{pool: pool}}
	b.pool = pool
	return b
}

// Subscribe registers a subscription and its delivery handler.
func (b *Bus) Subscribe(s Subscription) {
	if b.names[s.Name] {
		panic("events: duplicate subscriber " + s.Name)
	}
	b.names[s.Name] = true
	b.subs = append(b.subs, s)
	jobs.HandleKind(b.queue, Delivery{Subscriber: s.Name}.Kind(),
		jobs.HandlerOptions{Tx: s.Tx, Permissions: s.Permissions, Queue: cmp.Or(s.Queue, DeliveryQueue)},
		func(ctx context.Context, p auth.Principal, job jobs.Job[Delivery]) error {
			return s.Handle(ctx, p, job.Args.Event)
		})
}

// Subscriptions is what the dispatcher serves.
func (b *Bus) Subscriptions() []Subscription { return b.subs }

// Publish appends the event to the event log (platform.events) in the
// caller's transaction (J7). It does not need to know the subscribers: the
// dispatcher fans out from the log, so a subscriber added by newer code still
// receives events written by older code.
func (b *Bus) Publish(ctx context.Context, by auth.Principal, e Envelope) error {
	tx, ok := database.TxFromContext(ctx)
	if !ok {
		return errors.New("events: Publish outside a transaction")
	}
	if e.EventType == "" || e.SchemaVersion == 0 || e.TenantID != by.TenantID {
		return errors.New("events: event_type, schema_version and the publisher's tenant are required")
	}
	// platform.events has no RLS (only the dispatcher reads it), so the
	// transaction's tenant is checked here, as jobs.Enqueue does.
	if tenant, ok := database.CurrentTenant(ctx); !ok || tenant != e.TenantID {
		return errors.New("events: the event's tenant differs from the transaction's tenant")
	}
	if err := b.ensureCursors(ctx); err != nil {
		return err
	}
	if e.EventID == uuid.Nil {
		e.EventID = uuid.New()
	}
	e.ActorID = by.ActorID
	e.Producer = b.producer
	e.OccurredAt = b.now()
	e.CorrelationID = observability.CorrelationID(ctx)
	e.Traceparent = observability.Traceparent(ctx)
	body, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO platform.events (event_id, event_type, tenant_id, envelope) VALUES ($1, $2, $3, $4)`,
		e.EventID, e.EventType, e.TenantID, body); err != nil {
		return err
	}
	// Wake the dispatchers once this commits (never inside it: see notifier).
	return database.AfterCommit(ctx, b.notify.wake)
}

// Publish marshals p and publishes it for one aggregate.
func Publish[P Payload](ctx context.Context, b *Bus, by auth.Principal, aggregateID uuid.UUID, aggregateVersion int64, p P) error {
	body, err := json.Marshal(p)
	if err != nil {
		return fmt.Errorf("events: encode %s: %w", p.EventType(), err)
	}
	return b.Publish(ctx, by, Envelope{
		EventType: p.EventType(), SchemaVersion: p.SchemaVersion(),
		AggregateID: aggregateID, AggregateVersion: aggregateVersion,
		TenantID: by.TenantID, Payload: body,
	})
}

// Decode returns the typed payload of e, or an error for another type or version.
func Decode[P Payload](e Envelope) (P, error) {
	var p P
	if e.EventType != p.EventType() || e.SchemaVersion != p.SchemaVersion() {
		return p, fmt.Errorf("events: got %s v%d, want %s v%d", e.EventType, e.SchemaVersion, p.EventType(), p.SchemaVersion())
	}
	if err := json.Unmarshal(e.Payload, &p); err != nil {
		return p, &apperr.Error{Kind: apperr.ErrInvalidInput, Message: "undecodable event payload", Cause: err}
	}
	return p, nil
}

// ensureCursors creates the subscriptions' cursors once per bus, and
// commits them before the publishing transaction can commit. It uses a
// connection of its own, outside the pool: the publishers waiting for it
// each hold a pool connection, so taking one from the pool could wait on
// them forever.
func (b *Bus) ensureCursors(ctx context.Context) error {
	if b.pool == nil {
		return nil
	}
	b.cursorsMu.Lock()
	defer b.cursorsMu.Unlock()
	if b.cursorsReady {
		return nil
	}
	if err := b.createCursors(ctx); err != nil {
		return fmt.Errorf("events: subscription cursors: %w", err)
	}
	b.cursorsReady = true
	return nil
}

func (b *Bus) createCursors(ctx context.Context) error {
	conn, err := pgx.ConnectConfig(ctx, b.pool.Config().ConnConfig.Copy())
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL ROLE platform_rw`); err != nil {
			return err
		}
		return insertCursors(ctx, tx, b.subs)
	})
}
