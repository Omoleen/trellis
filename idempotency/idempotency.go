// Package idempotency makes mutating operations safe to retry (§6.5): a key
// sent twice runs the mutation once and replays its response.
package idempotency

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
)

// Request identifies one attempt: who and what (Scope), the client's key, and
// a hash of the request so a reused key with a different body is caught.
type Request struct {
	Scope string
	Key   string
	Hash  []byte
}

// ScopeFor is the scope of an operation for a principal. The operation name
// keeps the same key on two endpoints apart.
func ScopeFor(p auth.Principal, operation string) string {
	return p.TenantID.String() + ":" + p.ActorID.String() + ":" + operation
}

// Response is what is stored and replayed.
type Response struct {
	Code int
	Body []byte
}

type Store struct {
	platform *database.TxManager // platform_rw: claims and records
	lease    time.Duration
}

// New uses lease as the time an attempt holds its claim (default 60s); a
// claim older than that belongs to an attempt that died.
func New(platform *database.TxManager, lease time.Duration) *Store {
	if lease <= 0 {
		lease = 60 * time.Second
	}
	return &Store{platform: platform, lease: lease}
}

var errReused = apperr.Invalid("idempotency key reused with a different request")

// Do runs fn once per (scope, key). fn MUST do its writes in one write
// transaction (ReadTx does not run commit hooks): the claim is marked
// committed inside it. replayed reports a stored response.
func (s *Store) Do(ctx context.Context, req Request, fn func(ctx context.Context) (Response, error)) (resp Response, replayed bool, err error) {
	token, stored, err := s.claim(ctx, req)
	if err != nil || stored != nil {
		if stored != nil {
			return *stored, true, nil
		}
		return Response{}, false, err
	}
	hook := func(ctx context.Context) error {
		tx, ok := database.TxFromContext(ctx)
		if !ok {
			return database.ErrNoTx
		}
		tag, err := tx.Exec(ctx, `
			UPDATE platform.idempotency SET status = 'committed'
			WHERE scope = $1 AND key = $2 AND claim_token = $3 AND status IN ('in_progress', 'committed')`,
			req.Scope, req.Key, token)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			// Another attempt took the claim over: this mutation must not commit.
			return apperr.InFlight("request is being retried elsewhere")
		}
		return nil
	}
	resp, err = fn(database.WithCommitHook(ctx, hook))
	if err != nil {
		// Nothing committed (status still in_progress): free the key so the
		// client can retry at once. A committed mutation keeps its claim.
		s.exec(ctx, `DELETE FROM platform.idempotency WHERE scope = $1 AND key = $2 AND claim_token = $3 AND status = 'in_progress'`,
			req.Scope, req.Key, token)
		return Response{}, false, err
	}
	s.exec(ctx, `
		UPDATE platform.idempotency SET status = 'completed', response_code = $4, response_body = $5
		WHERE scope = $1 AND key = $2 AND claim_token = $3`,
		req.Scope, req.Key, token, resp.Code, resp.Body)
	return resp, false, nil
}

// claim returns a fresh claim token, or the stored response to replay.
func (s *Store) claim(ctx context.Context, req Request) (token uuid.UUID, stored *Response, err error) {
	token = uuid.New()
	err = s.platform.WithinTx(ctx, database.Platform(), func(ctx context.Context) error {
		conn := s.platform.Conn(ctx)
		tag, err := conn.Exec(ctx, `
			INSERT INTO platform.idempotency (scope, key, request_hash, claim_token, status, locked_until)
			VALUES ($1, $2, $3, $4, 'in_progress', now() + make_interval(secs => $5))
			ON CONFLICT (scope, key) DO NOTHING`,
			req.Scope, req.Key, req.Hash, token, s.lease.Seconds())
		if err != nil || tag.RowsAffected() == 1 {
			return err
		}
		var (
			hash   []byte
			status string
			live   bool
			code   *int
			body   []byte
		)
		err = conn.QueryRow(ctx, `
			SELECT request_hash, status, locked_until > now(), response_code, response_body
			FROM platform.idempotency WHERE scope = $1 AND key = $2 FOR UPDATE`,
			req.Scope, req.Key).Scan(&hash, &status, &live, &code, &body)
		if errors.Is(err, pgx.ErrNoRows) {
			return apperr.InFlight("request is being retried; try again") // deleted between the two statements
		}
		if err != nil {
			return err
		}
		switch {
		case !bytes.Equal(hash, req.Hash):
			return errReused
		case status == "completed" && code != nil:
			stored = &Response{Code: *code, Body: body}
			return nil
		case status == "committed" || status == "completed":
			return apperr.Conflict("already processed; fetch the resource")
		case live:
			return apperr.InFlight("a request with this idempotency key is still in progress")
		}
		// An earlier attempt died before committing: take its claim over.
		_, err = conn.Exec(ctx, `
			UPDATE platform.idempotency SET claim_token = $3, locked_until = now() + make_interval(secs => $4)
			WHERE scope = $1 AND key = $2`, req.Scope, req.Key, token, s.lease.Seconds())
		return err
	})
	return token, stored, err
}

// exec runs a bookkeeping statement after the operation. Its failure is not
// the caller's: the operation's outcome stands, and the row is cleaned up by
// its lease (in_progress) or by retention.
func (s *Store) exec(ctx context.Context, sql string, args ...any) {
	_ = s.platform.WithinTx(context.WithoutCancel(ctx), database.Platform(), func(ctx context.Context) error {
		_, err := s.platform.Conn(ctx).Exec(ctx, sql, args...)
		if err != nil {
			return fmt.Errorf("idempotency bookkeeping: %w", err)
		}
		return nil
	})
}
