package database

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// pipeTx is a pgx.Tx whose BEGIN, role and tenant travel with its first
// statement, in one pipelined round trip (pgx's Batch.BeginTx), instead of
// a round trip of their own: Conn.BeginTx waits for BEGIN's reply. A
// transaction that runs no statement costs no round trip at all. Once
// begun, every call goes to pgx's own transaction. River accepts any
// pgx.Tx, so the jobs enqueued and completed in it share the saving.
//
// A statement that cannot join a pipeline (several statements in one
// string, or per-query options in args) begins first, in a round trip of
// its own, and so do CopyFrom, SendBatch, Prepare, LargeObjects and Begin.
//
// A read-only transaction sends no BEGIN or COMMIT at all (implicit):
// each statement goes with the role, the tenant and read-only mode in a
// pipeline of its own, which Postgres runs as one implicit transaction
// (the settings are local to it). Read-only transactions run at READ
// COMMITTED, where every statement takes its own snapshot anyway, so
// nothing a caller can observe changes. Anything implicit mode cannot do
// (a savepoint, COPY, a statement not yet prepared on the connection)
// turns the rest of the transaction into an explicit one.
type pipeTx struct {
	conn      *pgxpool.Conn
	role      string
	opts      pgx.TxOptions
	setupSQL  string
	setupArgs []any
	implicit  bool // read-only, no explicit transaction (yet)

	tx       pgx.Tx // pgx's transaction, once BEGIN was sent (it may have failed)
	closed   bool   // committed or rolled back; the connection is released
	beginErr error  // why BEGIN or its setup failed, if they did
}

func beginPipelined(ctx context.Context, pool *pgxpool.Pool, readOnly bool, role string, scope Scope) (*pipeTx, error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	t := &pipeTx{conn: conn, role: role, setupArgs: []any{role}}
	if readOnly {
		t.opts.AccessMode = pgx.ReadOnly
		t.implicit = true
	}
	t.setupSQL = "SELECT set_config('role', $1, true)"
	if scope.tenant {
		t.setupSQL += ", set_config('app.tenant_id', $2, true)"
		t.setupArgs = append(t.setupArgs, scope.tenantID.String())
	}
	return t, nil
}

// send sends BEGIN, the setup and then stmt (if any) in one batch, and
// reads BEGIN's and the setup's results. The caller reads stmt's and
// closes the batch.
func (t *pipeTx) send(ctx context.Context, stmt func(b *pgx.Batch)) (pgx.BatchResults, error) {
	if t.implicit {
		return t.sendImplicit(ctx, stmt)
	}
	b := &pgx.Batch{}
	b.BeginTx(t.opts)
	b.Queue(t.setupSQL, t.setupArgs...)
	if stmt != nil {
		stmt(b)
	}
	br := t.conn.SendBatch(ctx, b)
	t.tx = br.Tx()
	if _, err := br.Exec(); err != nil {
		_ = br.Close() // the begin error is the one to report
		if stmt != nil {
			// BEGIN did not run, most often because pgx prepares a batch's
			// new statements before sending it: as the connection's own
			// role, which may not see the domain's schema. Begin on its
			// own instead; the statement is then prepared as the domain's
			// role and cached, and pipelines next time on this connection.
			t.tx = nil
			return nil, errNotPipelined
		}
		t.beginErr = err
		return nil, t.beginError()
	}
	if _, err := br.Exec(); err != nil {
		t.beginErr = err
		_ = br.Close() // the setup error is the one to report
		return nil, t.beginError()
	}
	return br, nil
}

var errNotPipelined = errors.New("database: statement not pipelined")

// sendImplicit sends the settings and stmt as one implicit transaction. If
// the batch fails at the settings, most often because pgx could not
// prepare stmt as the connection's own role, the transaction turns
// explicit (errNotPipelined): an explicit BEGIN then reports a genuine
// settings failure, or prepares stmt as the domain's role.
func (t *pipeTx) sendImplicit(ctx context.Context, stmt func(b *pgx.Batch)) (pgx.BatchResults, error) {
	b := &pgx.Batch{}
	b.Queue(t.setupSQL+", set_config('transaction_read_only', 'on', true)", t.setupArgs...)
	stmt(b)
	br := t.conn.SendBatch(ctx, b)
	if _, err := br.Exec(); err != nil {
		_ = br.Close()
		t.implicit = false
		return nil, errNotPipelined
	}
	return br, nil
}

// setRole changes the role later statements run as (a cross-domain call in
// a read-only transaction, §3.1): in implicit mode by the settings each
// statement carries, else with SET LOCAL ROLE.
func (t *pipeTx) setRole(ctx context.Context, role string) error {
	if t.implicit {
		t.setupArgs[0] = role
		return nil
	}
	if err := t.ensure(ctx); err != nil {
		return err
	}
	_, err := t.tx.Exec(ctx, "SET LOCAL ROLE "+pgx.Identifier{role}.Sanitize())
	return err
}

func (t *pipeTx) beginError() error { return fmt.Errorf("begin as %s: %w", t.role, t.beginErr) }

// ensure begins in a round trip of its own, for calls that cannot be
// pipelined with BEGIN.
func (t *pipeTx) ensure(ctx context.Context) error {
	t.implicit = false
	switch {
	case t.closed:
		return pgx.ErrTxClosed
	case t.beginErr != nil:
		return t.beginError()
	case t.tx != nil:
		return nil
	}
	br, err := t.send(ctx, nil)
	if err != nil {
		return err
	}
	return br.Close()
}

// pipelinable reports whether a statement can share BEGIN's pipeline: one
// statement, and no per-query options (exec mode, result formats,
// rewriters such as pgx.NamedArgs) in args.
func (t *pipeTx) pipelinable(sql string, args []any) bool {
	if t.tx != nil || t.closed {
		return false
	}
	if len(args) == 0 && strings.Contains(sql, ";") {
		return false
	}
	if len(args) > 0 {
		switch args[0].(type) {
		case pgx.QueryExecMode, pgx.QueryResultFormats, pgx.QueryResultFormatsByOID, pgx.QueryRewriter:
			return false
		}
	}
	return true
}

func (t *pipeTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if !t.pipelinable(sql, args) {
		if err := t.ensure(ctx); err != nil {
			return pgconn.CommandTag{}, err
		}
		return t.tx.Exec(ctx, sql, args...)
	}
	br, err := t.send(ctx, func(b *pgx.Batch) { b.Queue(sql, args...) })
	if errors.Is(err, errNotPipelined) {
		if err := t.ensure(ctx); err != nil {
			return pgconn.CommandTag{}, err
		}
		return t.tx.Exec(ctx, sql, args...)
	}
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	tag, err := br.Exec()
	if cerr := br.Close(); err == nil && cerr != nil {
		err = cerr
	}
	return tag, err
}

func (t *pipeTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if !t.pipelinable(sql, args) {
		if err := t.ensure(ctx); err != nil {
			return nil, err
		}
		return t.tx.Query(ctx, sql, args...)
	}
	br, err := t.send(ctx, func(b *pgx.Batch) { b.Queue(sql, args...) })
	if errors.Is(err, errNotPipelined) {
		if err := t.ensure(ctx); err != nil {
			return nil, err
		}
		return t.tx.Query(ctx, sql, args...)
	}
	if err != nil {
		return nil, err
	}
	rows, err := br.Query()
	if err != nil {
		_ = br.Close()
		return nil, err
	}
	return &batchRows{Rows: rows, br: br}, nil
}

func (t *pipeTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	rows, err := t.Query(ctx, sql, args...)
	return &singleRow{rows: rows, err: err}
}

func (t *pipeTx) CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, src pgx.CopyFromSource) (int64, error) {
	if err := t.ensure(ctx); err != nil {
		return 0, err
	}
	return t.tx.CopyFrom(ctx, table, columns, src)
}

func (t *pipeTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	if err := t.ensure(ctx); err != nil {
		return errBatch{err: err}
	}
	return t.tx.SendBatch(ctx, b)
}

func (t *pipeTx) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	if err := t.ensure(ctx); err != nil {
		return nil, err
	}
	return t.tx.Prepare(ctx, name, sql)
}

// LargeObjects begins first; it has no error to report one, so it returns
// a value whose calls fail if BEGIN did.
func (t *pipeTx) LargeObjects() pgx.LargeObjects {
	if err := t.ensure(context.Background()); err != nil || t.tx == nil {
		return pgx.LargeObjects{}
	}
	return t.tx.LargeObjects()
}

// Conn returns the connection, for its configuration. Statements run on it
// directly bypass the transaction.
func (t *pipeTx) Conn() *pgx.Conn { return t.conn.Conn() }

// Begin starts a savepoint (pgx's nested transaction).
func (t *pipeTx) Begin(ctx context.Context) (pgx.Tx, error) {
	if err := t.ensure(ctx); err != nil {
		return nil, err
	}
	return t.tx.Begin(ctx)
}

func (t *pipeTx) Commit(ctx context.Context) error {
	if t.closed {
		return pgx.ErrTxClosed
	}
	defer t.release()
	if t.tx == nil {
		return nil // nothing ran, so there is nothing to commit
	}
	return t.tx.Commit(ctx)
}

func (t *pipeTx) Rollback(ctx context.Context) error {
	if t.closed {
		return pgx.ErrTxClosed
	}
	defer t.release()
	if t.tx == nil {
		return nil
	}
	err := t.tx.Rollback(ctx)
	if errors.Is(err, pgx.ErrTxClosed) {
		return nil // BEGIN itself failed: no transaction was open
	}
	return err
}

// release returns the connection; the pool destroys it if a transaction is
// still open on it (a failed COMMIT or ROLLBACK).
func (t *pipeTx) release() {
	t.closed = true
	t.conn.Release()
}

// batchRows closes its batch with its rows, so the connection is free again.
type batchRows struct {
	pgx.Rows
	br     pgx.BatchResults
	closed bool
	err    error
}

func (r *batchRows) Next() bool {
	if r.Rows.Next() {
		return true
	}
	r.Close()
	return false
}

func (r *batchRows) Close() {
	if r.closed {
		return
	}
	r.closed = true
	r.Rows.Close()
	r.err = r.br.Close()
}

func (r *batchRows) Err() error {
	if err := r.Rows.Err(); err != nil {
		return err
	}
	return r.err
}

// singleRow is QueryRow's result, as pgx's: the first row, or ErrNoRows.
type singleRow struct {
	rows pgx.Rows
	err  error
}

func (r *singleRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	defer r.rows.Close()
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return pgx.ErrNoRows
	}
	if err := r.rows.Scan(dest...); err != nil {
		return err
	}
	r.rows.Close()
	return r.rows.Err()
}

// errBatch is the BatchResults of a batch that could not be sent.
type errBatch struct{ err error }

func (b errBatch) Exec() (pgconn.CommandTag, error) { return pgconn.CommandTag{}, b.err }
func (b errBatch) Query() (pgx.Rows, error)         { return nil, b.err }
func (b errBatch) QueryRow() pgx.Row                { return &singleRow{err: b.err} }
func (b errBatch) Close() error                     { return b.err }
func (b errBatch) Tx() pgx.Tx                       { return nil }
