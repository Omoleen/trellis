package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/observability"
)

// Args is a job's payload: a struct whose Kind names its handler forever.
type Args interface{ Kind() string }

// Message is what every backend carries.
type Message struct {
	ID          uuid.UUID       `json:"id"`
	Kind        string          `json:"kind"`
	Queue       string          `json:"queue"`
	TenantID    uuid.UUID       `json:"tenant_id"` // uuid.Nil: a platform job (J9)
	ActorID     uuid.UUID       `json:"actor_id"`  // the user whose action caused the job
	DedupKey    string          `json:"dedup_key"` // a second insert with the same key is dropped
	Payload     json.RawMessage `json:"payload"`
	RunAt       time.Time       `json:"run_at"`
	MaxAttempts int             `json:"max_attempts"`
	Traceparent string          `json:"traceparent,omitempty"`
	Attempt     int             `json:"-"` // set by the driver on delivery; 1 on the first
}

// Job is a delivered message with its decoded Args.
type Job[A Args] struct {
	Message
	Args A
}

// Completer marks the message done inside tx. It reports false when the
// message was already done (a redelivery), in which case the handler is
// skipped. River completes the job row (JobCompleteTx); broker drivers write
// an inbox row.
type Completer func(ctx context.Context, tx pgx.Tx) (fresh bool, err error)

// Deliver handles one message: nil acknowledges it; a *CancelError ends it
// for good; any other error asks the driver to retry it with its backoff.
type Deliver func(ctx context.Context, m Message, done Completer) error

type QueueConfig struct {
	Name       string
	MaxWorkers int
}

// Driver is a queue backend. Retries, backoff, dead letters and their
// tooling are the driver's own (River: retryable/discarded states and River UI).
type Driver interface {
	InsertTx(ctx context.Context, tx pgx.Tx, msgs []Message) error
	Run(queues []QueueConfig, deliver Deliver) error
	Stop(ctx context.Context) error
}

// CancelError marks a permanent failure: the driver must not retry it.
type CancelError struct{ Err error }

func (e *CancelError) Error() string { return "permanent: " + e.Err.Error() }
func (e *CancelError) Unwrap() error { return e.Err }

type HandlerOptions struct {
	// Tx is the transaction manager of the domain that owns the handler, so
	// the handler's writes run under that domain's role (§3.1). Required.
	Tx          *database.TxManager
	Permissions []string      // what the job's system principal may do
	Timeout     time.Duration // default 1 minute
	External    bool          // calls the outside world: runs outside a transaction (J3)
	// Queue is where this kind's jobs go: the queue belongs to the task, not
	// to the call that enqueues it. Default "default". External handlers must
	// name another queue, so slow outbound calls never share worker slots
	// with fast database jobs.
	Queue string
}

type EnqueueOptions struct {
	DedupKey    string    // default: none (every enqueue is a new job)
	RunAt       time.Time // default: now
	MaxAttempts int       // default 25
}

type handler struct {
	opts HandlerOptions
	run  func(ctx context.Context, p auth.Principal, m Message) error
}

type Queue struct {
	driver   Driver
	logger   *slog.Logger
	now      func() time.Time
	handlers map[string]handler
	declared map[string]bool // queues the platform owns, known before any handler uses them
}

// New creates the queue. Modules register handlers on it, then the app builds
// the driver from Kinds() and attaches it.
func New(logger *slog.Logger, now func() time.Time) *Queue {
	return &Queue{logger: logger, now: now, handlers: map[string]handler{}, declared: map[string]bool{DefaultQueue: true}}
}

// Attach sets the driver, after every handler is registered.
func (q *Queue) Attach(d Driver) { q.driver = d }

// DefaultQueue is the queue of handlers that do not name one.
const DefaultQueue = "default"

// Declare names a queue the platform owns (default, events), so a worker
// may consume it before any handler uses it: a new app with no
// subscriptions still starts with the standard WORKER_QUEUES.
func (q *Queue) Declare(name string) { q.declared[name] = true }

// Queues lists the queues the registered handlers use, and the declared ones.
func (q *Queue) Queues() []string {
	set := map[string]bool{}
	for n := range q.declared {
		set[n] = true
	}
	for _, h := range q.handlers {
		set[h.opts.Queue] = true
	}
	names := make([]string, 0, len(set))
	for n := range set {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// ParseQueues reads a worker deployment's queues, WORKER_QUEUES:
// "default:10,external:4" (name:concurrency). Every queue must be used by a
// registered handler or declared by the platform, so a typo fails at startup instead of leaving a queue
// unconsumed.
func (q *Queue) ParseQueues(spec string) ([]QueueConfig, error) {
	used := map[string]bool{}
	for _, n := range q.Queues() {
		used[n] = true
	}
	var out []QueueConfig
	seen := map[string]bool{}
	for _, part := range strings.Split(spec, ",") {
		name, n, ok := strings.Cut(strings.TrimSpace(part), ":")
		workers, err := strconv.Atoi(n)
		if !ok || name == "" || err != nil || workers <= 0 {
			return nil, fmt.Errorf("jobs: queue %q: want name:concurrency, e.g. default:10", part)
		}
		if seen[name] {
			return nil, fmt.Errorf("jobs: queue %q listed twice", name)
		}
		if !used[name] {
			return nil, fmt.Errorf("jobs: queue %q has no handlers (queues in use: %v)", name, q.Queues())
		}
		seen[name] = true
		out = append(out, QueueConfig{Name: name, MaxWorkers: workers})
	}
	return out, nil
}

// Timeout is kind's handler timeout; zero for an unregistered kind.
func (q *Queue) Timeout(kind string) time.Duration { return q.handlers[kind].opts.Timeout }

// MaxTimeout is the longest handler timeout: a driver must not take a job
// still running for less than that as abandoned.
func (q *Queue) MaxTimeout() time.Duration {
	longest := time.Duration(0)
	for _, h := range q.handlers {
		longest = max(longest, h.opts.Timeout)
	}
	return longest
}

// Kinds lists the registered kinds; the driver registers one worker per kind.
func (q *Queue) Kinds() []string {
	kinds := make([]string, 0, len(q.handlers))
	for k := range q.handlers {
		kinds = append(kinds, k)
	}
	return kinds
}

// Handle registers the handler for A's kind.
func Handle[A Args](q *Queue, opts HandlerOptions, h func(ctx context.Context, p auth.Principal, job Job[A]) error) {
	var zero A
	HandleKind(q, zero.Kind(), opts, h)
}

// HandleKind registers a handler under an explicit kind, for Args types whose
// kind depends on a field (event deliveries: one kind per subscriber).
func HandleKind[A Args](q *Queue, kind string, opts HandlerOptions, h func(ctx context.Context, p auth.Principal, job Job[A]) error) {
	if _, dup := q.handlers[kind]; dup {
		panic("jobs: duplicate handler for " + kind)
	}
	if opts.Tx == nil {
		panic("jobs: HandlerOptions.Tx is required for " + kind)
	}
	if opts.Timeout <= 0 {
		opts.Timeout = time.Minute
	}
	if opts.Queue == "" {
		opts.Queue = DefaultQueue
	}
	if opts.External && opts.Queue == DefaultQueue {
		panic("jobs: external handler " + kind + " must name its own queue (HandlerOptions.Queue)")
	}
	q.handlers[kind] = handler{opts: opts, run: func(ctx context.Context, p auth.Principal, m Message) error {
		var args A
		if err := json.Unmarshal(m.Payload, &args); err != nil {
			return &apperr.Error{Kind: apperr.ErrInvalidInput, Message: "undecodable job payload", Cause: err}
		}
		return h(ctx, p, Job[A]{Message: m, Args: args})
	}}
}

// Enqueue records a job in the caller's transaction (J1). by is who causes
// it; for a tenant job its tenant must match the transaction's. The job is
// checked now and inserted with the transaction's other jobs, in one
// statement, just before it commits.
func Enqueue[A Args](ctx context.Context, q *Queue, by auth.Principal, args A, opts EnqueueOptions) error {
	if !database.InTx(ctx) {
		return errors.New("jobs: Enqueue outside a transaction")
	}
	if tenant, ok := database.CurrentTenant(ctx); ok && tenant != by.TenantID {
		return errors.New("jobs: principal tenant differs from the transaction's tenant")
	}
	h, ok := q.handlers[args.Kind()]
	if !ok {
		// Every binary registers every handler (module.WorkerModule), so an
		// unknown kind is a missing registration, not a job for later.
		return fmt.Errorf("jobs: no handler registered for %q", args.Kind())
	}
	payload, err := json.Marshal(args)
	if err != nil {
		return fmt.Errorf("jobs: encode %s: %w", args.Kind(), err)
	}
	m := Message{
		ID: uuid.New(), Kind: args.Kind(), Queue: h.opts.Queue, TenantID: by.TenantID, ActorID: by.ActorID,
		DedupKey: opts.DedupKey, Payload: payload, RunAt: opts.RunAt, MaxAttempts: opts.MaxAttempts,
		Traceparent: observability.Traceparent(ctx),
	}
	if by.Kind == auth.KindSystem && by.OnBehalfOf != uuid.Nil {
		m.ActorID = by.OnBehalfOf
	}
	if m.RunAt.IsZero() {
		m.RunAt = q.now()
	}
	if m.MaxAttempts <= 0 {
		m.MaxAttempts = 25
	}
	if q.driver == nil {
		return errors.New("jobs: no driver attached")
	}
	return database.BeforeCommitBatch(ctx, insertBatch{q}, m, q.insertAll)
}

// insertBatch keys a transaction's jobs for one queue.
type insertBatch struct{ q *Queue }

func (q *Queue) insertAll(ctx context.Context, items []any) error {
	tx, ok := database.TxFromContext(ctx)
	if !ok {
		return database.ErrNoTx
	}
	msgs := make([]Message, len(items))
	for i, it := range items {
		m, ok := it.(Message)
		if !ok {
			return fmt.Errorf("jobs: batch holds a %T", it)
		}
		msgs[i] = m
	}
	return q.driver.InsertTx(ctx, tx, msgs)
}

// Deliver is called by the driver for every message.
func (q *Queue) Deliver(ctx context.Context, m Message, done Completer) error {
	h, ok := q.handlers[m.Kind]
	if !ok {
		// Not registered in this binary yet (rolling deploy): retried later.
		return fmt.Errorf("jobs: no handler for %q", m.Kind)
	}
	// Handlers read from the primary: a replica may not have replayed the
	// write that enqueued this job (§10.8).
	runCtx, cancel := context.WithTimeout(database.Primary(observability.ContinueTrace(ctx, m.Traceparent)), h.opts.Timeout)
	defer cancel()
	err := recovered(func() error { return q.runOnce(runCtx, h, m, done) })
	if err == nil {
		return nil
	}
	if ctx.Err() == nil && permanent(err) {
		q.logger.WarnContext(ctx, "job cancelled", "kind", m.Kind, "id", m.ID, "err", err)
		return &CancelError{Err: err} // J4
	}
	return err // retried by the driver; never cancelled on shutdown (J6)
}

func (q *Queue) runOnce(ctx context.Context, h handler, m Message, done Completer) error {
	scope := database.Platform()
	if m.TenantID != uuid.Nil {
		scope = database.Tenant(m.TenantID)
	}
	p := auth.System("job:"+m.Kind, m.TenantID, m.ActorID, h.opts.Permissions...)
	if h.opts.External {
		// External effects cannot share a transaction (J3), so they run at
		// least once whatever completes them: returning nil lets the driver
		// acknowledge the job its own way (River batches completions off
		// the job's path). A transaction of its own only to complete it
		// cost a BEGIN and a COMMIT per job and guaranteed nothing more.
		return h.run(ctx, p, m)
	}
	return h.opts.Tx.WithinTx(ctx, scope, func(ctx context.Context) error {
		tx, _ := database.TxFromContext(ctx)
		fresh, err := done(ctx, tx)
		if err != nil || !fresh {
			return err // !fresh: already done (J2)
		}
		return h.run(ctx, p, m)
	})
}

// Periodic is a job enqueued at the start of every window by the scheduler (§7.6).
type Periodic struct {
	Name  string // stable; part of every tick's dedup key
	Every time.Duration
	Args  func(window time.Time) Args // the job to enqueue for this window; its handler sets the queue
}

// Registry is what a WorkerModule contributes.
type Registry struct {
	Queue    *Queue
	Periodic []Periodic
}

// permanent: errors that will fail the same way on every retry.
func permanent(err error) bool {
	return errors.Is(err, apperr.ErrInvalidInput) ||
		errors.Is(err, apperr.ErrNotFound) ||
		errors.Is(err, apperr.ErrForbidden) ||
		errors.Is(err, apperr.ErrUnauthenticated) ||
		(errors.Is(err, apperr.ErrConflict) && !apperr.IsRetryable(err))
}

func recovered(fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("job panicked: %v\n%s", r, debug.Stack())
		}
	}()
	return fn()
}
