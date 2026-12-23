package database

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/omoleen/trellis/apperr"
)

// DBTX is satisfied by *pgxpool.Pool and pgx.Tx and matches the interface sqlc
// generates for pgx/v5 (including :copyfrom and :batch queries).
type DBTX interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, src pgx.CopyFromSource) (int64, error)
	SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults
}

// Scope says which tenant a transaction runs as. Platform() is for platform
// tables only; RLS hides every tenant row from it.
type Scope struct {
	tenantID uuid.UUID
	tenant   bool
}

func Tenant(id uuid.UUID) Scope {
	if id == uuid.Nil {
		panic("database.Tenant: nil tenant id")
	}
	return Scope{tenantID: id, tenant: true}
}

func Platform() Scope { return Scope{} }

// App is the scope of every transaction in an app generated with
// `--tenancy=none` (ADR-6): its tables have no tenant_id and no RLS, so
// there is no tenant to set. It runs like Platform(); the name says the
// transaction is the app's own, not the platform's.
func App() Scope { return Scope{} }

type hooks struct {
	before  []func(context.Context) error
	after   []func(context.Context)
	batches []*batch
}

// batch is what BeforeCommitBatch collected under one key.
type batch struct {
	key   any
	items []any
	flush func(ctx context.Context, items []any) error
}

func (h *hooks) add(key, item any, flush func(context.Context, []any) error) {
	for _, b := range h.batches {
		if b.key == key {
			b.items = append(b.items, item)
			return
		}
	}
	h.batches = append(h.batches, &batch{key: key, items: []any{item}, flush: flush})
}

type txState struct {
	tx       pgx.Tx // the transaction, or the innermost savepoint
	scope    Scope
	readOnly bool
	role     string // the role statements currently run as
	strict   bool   // the owning domain is strict: no other role may join
	hooks    *hooks
}

type txKey struct{}

var (
	ErrNoTx = errors.New("database: no transaction in context")
	// ErrReadOnlyTx is returned when a commit hook is registered on a
	// read-only transaction, where it would never run.
	ErrReadOnlyTx = errors.New("database: commit hooks need a read-write transaction")
)

const (
	maxRetries    = 3
	commitTimeout = 10 * time.Second
)

type TxManager struct {
	pool     *pgxpool.Pool // primary
	replicas *ReplicaSet   // nil: every transaction uses the primary (§10.8)
	role     string        // the domain's role, e.g. billing_rw (§3.1)
	strict   bool          // refuse to share a transaction with another role
}

var roleName = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

func NewTxManager(pool *pgxpool.Pool, replicas *ReplicaSet, role string, strict bool) *TxManager {
	if !roleName.MatchString(role) {
		panic("database: invalid role name " + role)
	}
	return &TxManager{pool: pool, replicas: replicas, role: role, strict: strict}
}

// WithinTx runs fn in a read-write transaction scoped to scope. A nested call
// joins the outer transaction. The outermost call retries fn on serialization
// failures and deadlocks.
func (m *TxManager) WithinTx(ctx context.Context, scope Scope, fn func(ctx context.Context) error) error {
	return m.within(ctx, scope, false, fn)
}

// ReadTx runs fn in a read-only transaction. Commit hooks never run for it.
func (m *TxManager) ReadTx(ctx context.Context, scope Scope, fn func(ctx context.Context) error) error {
	return m.within(ctx, scope, true, fn)
}

func (m *TxManager) within(ctx context.Context, scope Scope, readOnly bool, fn func(ctx context.Context) error) error {
	if cur, ok := current(ctx); ok {
		if cur.scope != scope {
			return errors.New("database: nested transaction changes tenant scope")
		}
		if cur.readOnly && !readOnly {
			return errors.New("database: read-write transaction nested in a read-only one")
		}
		if cur.role == m.role {
			return fn(ctx)
		}
		if cur.strict || m.strict {
			return fmt.Errorf("database: %s joined a %s transaction (strict domains)", m.role, cur.role)
		}
		return m.asRole(ctx, cur, fn)
	}
	for attempt := 1; ; attempt++ {
		err := m.run(ctx, scope, readOnly, fn)
		if errors.Is(err, errReplicaBehind) || errors.Is(err, errReplicaDown) {
			// The replica has not replayed the caller's last write, or failed
			// since its last health check: this read goes to the primary.
			ctx = Primary(ctx)
			attempt--
			continue
		}
		if err == nil {
			return nil
		}
		if attempt > maxRetries || !retryable(err) {
			return unavailable(ctx, err)
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(time.Duration(attempt) * 25 * time.Millisecond):
		}
	}
}

func (m *TxManager) run(ctx context.Context, scope Scope, readOnly bool, fn func(ctx context.Context) error) (err error) {
	pool, onReplica := m.pool, false
	if readOnly && m.replicas != nil && !primaryOnly(ctx) {
		if r := m.replicas.pick(); r != nil {
			pool, onReplica = r, true
		}
	}
	// BEGIN, the role and the tenant travel with the first statement
	// (pipeTx): one round trip fewer per transaction.
	tx, err := beginPipelined(ctx, pool, readOnly, m.role, scope)
	if err != nil {
		if onReplica && ctx.Err() == nil {
			return fmt.Errorf("%w: %w", errReplicaDown, err)
		}
		return fmt.Errorf("begin as %s: %w", m.role, err)
	}
	defer func() {
		rbErr := tx.Rollback(context.WithoutCancel(ctx))
		if rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			err = errors.Join(err, fmt.Errorf("rollback: %w", rbErr))
		}
		// A replica that failed at BEGIN (now sent with the first
		// statement) is down for this read: it goes to the primary.
		if err != nil && onReplica && tx.beginErr != nil && ctx.Err() == nil && connectionLost(tx.beginErr) {
			err = fmt.Errorf("%w: %w", errReplicaDown, err)
		}
	}()
	if onReplica {
		if err := checkReplayed(ctx, tx); err != nil {
			return err
		}
	}
	state := &txState{tx: tx, scope: scope, readOnly: readOnly, role: m.role, strict: m.strict, hooks: &hooks{}}
	if !readOnly {
		state.hooks.before = append(state.hooks.before, contextHooks(ctx)...)
	}
	txCtx := context.WithValue(ctx, txKey{}, state)
	if err := fn(txCtx); err != nil {
		return err
	}
	// A read-only transaction has no hooks: context hooks are not attached to
	// it, and BeforeCommit/AfterCommit refuse to register on it.
	for _, h := range state.hooks.before {
		if err := h(txCtx); err != nil {
			return err
		}
	}
	for _, b := range state.hooks.batches { // after the hooks: a hook may add items
		if err := b.flush(txCtx, b.items); err != nil {
			return err
		}
	}
	commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
	defer cancel()
	if err := tx.Commit(commitCtx); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	if !readOnly && m.replicas != nil {
		recordWritePosition(context.WithoutCancel(ctx), m.pool)
	}
	for _, h := range state.hooks.after {
		h(context.WithoutCancel(ctx))
	}
	return nil
}

// Savepoint runs fn in a savepoint of the current transaction. If fn fails,
// only its work (and the hooks it registered) is rolled back.
func (m *TxManager) Savepoint(ctx context.Context, fn func(ctx context.Context) error) (err error) {
	cur, ok := current(ctx)
	if !ok {
		return ErrNoTx
	}
	sp, err := cur.tx.Begin(ctx)
	if err != nil {
		return fmt.Errorf("savepoint: %w", err)
	}
	defer func() {
		rbErr := sp.Rollback(context.WithoutCancel(ctx))
		if rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			err = errors.Join(err, fmt.Errorf("rollback savepoint: %w", rbErr))
		}
	}()
	child := &txState{tx: sp, scope: cur.scope, readOnly: cur.readOnly, role: cur.role, strict: cur.strict, hooks: &hooks{}}
	if err := fn(context.WithValue(ctx, txKey{}, child)); err != nil {
		return err
	}
	if err := sp.Commit(ctx); err != nil { // RELEASE SAVEPOINT
		return fmt.Errorf("release savepoint: %w", err)
	}
	cur.hooks.before = append(cur.hooks.before, child.hooks.before...)
	cur.hooks.after = append(cur.hooks.after, child.hooks.after...)
	for _, b := range child.hooks.batches {
		for _, it := range b.items {
			cur.hooks.add(b.key, it, b.flush)
		}
	}
	return nil
}

// asRole runs fn inside the caller's transaction as this manager's role, then
// switches back, so a cross-domain call stays atomic but each domain's code
// keeps its own privileges.
func (m *TxManager) asRole(ctx context.Context, cur *txState, fn func(ctx context.Context) error) error {
	if err := setRole(ctx, cur.tx, m.role); err != nil {
		return err
	}
	inner := *cur
	inner.role = m.role
	err := fn(context.WithValue(ctx, txKey{}, &inner))
	if resetErr := setRole(ctx, cur.tx, cur.role); resetErr != nil {
		return errors.Join(err, resetErr)
	}
	return err
}

func setRole(ctx context.Context, tx pgx.Tx, role string) error {
	if p, ok := tx.(*pipeTx); ok {
		if err := p.setRole(ctx, role); err != nil {
			return fmt.Errorf("set role %s: %w", role, err)
		}
		return nil
	}
	if _, err := tx.Exec(ctx, "SET LOCAL ROLE "+pgx.Identifier{role}.Sanitize()); err != nil {
		return fmt.Errorf("set role %s: %w", role, err)
	}
	return nil
}

// Conn returns the current transaction, or the pool outside one. Outside a
// transaction the connection has no table privileges (app_rw is NOINHERIT).
func (m *TxManager) Conn(ctx context.Context) DBTX {
	if cur, ok := current(ctx); ok {
		return cur.tx
	}
	return m.pool
}

// TxFromContext returns the current transaction (used by jobs.Enqueue).
func TxFromContext(ctx context.Context) (pgx.Tx, bool) {
	cur, ok := current(ctx)
	if !ok {
		return nil, false
	}
	return cur.tx, true
}

// InTx reports whether ctx carries a transaction.
func InTx(ctx context.Context) bool {
	_, ok := current(ctx)
	return ok
}

// CurrentTenant returns the tenant of the current transaction, if it has one.
func CurrentTenant(ctx context.Context) (uuid.UUID, bool) {
	cur, ok := current(ctx)
	if !ok || !cur.scope.tenant {
		return uuid.Nil, false
	}
	return cur.scope.tenantID, true
}

type ctxHooksKey struct{}

// WithCommitHook attaches fn to every read-write transaction started under
// ctx: it runs inside the transaction, just before commit, and its error
// aborts the commit. The idempotency middleware uses it to mark its claim
// committed together with the request's writes (§6.5).
func WithCommitHook(ctx context.Context, fn func(ctx context.Context) error) context.Context {
	prev := contextHooks(ctx)
	next := make([]func(context.Context) error, 0, len(prev)+1)
	next = append(append(next, prev...), fn)
	return context.WithValue(ctx, ctxHooksKey{}, next)
}

func contextHooks(ctx context.Context) []func(context.Context) error {
	hs, _ := ctx.Value(ctxHooksKey{}).([]func(context.Context) error)
	return hs
}

// BeforeCommit registers fn to run inside the transaction just before commit.
// An error from fn aborts the commit.
func BeforeCommit(ctx context.Context, fn func(ctx context.Context) error) error {
	cur, ok := current(ctx)
	if !ok {
		return ErrNoTx
	}
	if cur.readOnly {
		return ErrReadOnlyTx
	}
	cur.hooks.before = append(cur.hooks.before, fn)
	return nil
}

// BeforeCommitBatch adds item to the transaction's batch under key. Just
// before commit, after the BeforeCommit hooks, flush runs once per key with
// every item the transaction added, in order; its error aborts the commit.
// Items added in a savepoint that rolls back are dropped with it. jobs uses
// it to insert all of a transaction's jobs in one statement.
func BeforeCommitBatch(ctx context.Context, key, item any, flush func(ctx context.Context, items []any) error) error {
	cur, ok := current(ctx)
	if !ok {
		return ErrNoTx
	}
	if cur.readOnly {
		return ErrReadOnlyTx
	}
	cur.hooks.add(key, item, flush)
	return nil
}

// AfterCommit registers fn to run after the transaction commits.
func AfterCommit(ctx context.Context, fn func(ctx context.Context)) error {
	cur, ok := current(ctx)
	if !ok {
		return ErrNoTx
	}
	if cur.readOnly {
		return ErrReadOnlyTx
	}
	cur.hooks.after = append(cur.hooks.after, fn)
	return nil
}

func current(ctx context.Context) (*txState, bool) {
	s, ok := ctx.Value(txKey{}).(*txState)
	return s, ok
}

// retryable covers serialization failures and deadlocks, queries a hot
// standby cancelled because of replay conflicts (also SQLSTATE 40001), and
// connection failures before anything reached the server (a fresh
// connection from the pool may work).
func retryable(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "40001" || pgErr.Code == "40P01"
	}
	return pgconn.SafeToRetry(err)
}

// unavailable turns a lost or refused database connection into
// apperr.Unavailable (503, retry later), so callers fail fast with an error
// that says what happened. Postgres commits atomically, so nothing is half
// done; after a connection lost during COMMIT the outcome is unknown, which
// is what idempotency keys are for. The caller's own cancellation stays as
// it is.
func unavailable(ctx context.Context, err error) error {
	if ctx.Err() != nil || !connectionLost(err) {
		return err
	}
	return apperr.Unavailable("database unavailable", err)
}

func connectionLost(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		// 08: connection exception; 57P01-57P03: the server is shutting
		// down, crashed, or not accepting connections yet.
		return strings.HasPrefix(pgErr.Code, "08") || pgErr.Code == "57P01" || pgErr.Code == "57P02" || pgErr.Code == "57P03"
	}
	var connectErr *pgconn.ConnectError
	var netErr net.Error
	return errors.As(err, &connectErr) || errors.As(err, &netErr) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) ||
		pgconn.SafeToRetry(err)
}
