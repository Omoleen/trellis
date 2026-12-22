//go:build integration

package idempotency_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/idempotency"
)

type world struct {
	pool    *pgxpool.Pool
	store   *idempotency.Store
	billing *database.TxManager
	tenant  uuid.UUID
	who     auth.Principal
	scope   string
}

func newWorld(t *testing.T, lease time.Duration) world {
	t.Helper()
	pool, err := database.NewPool(context.Background(), pg.DB(t).AppURL, "idem-test", 8, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	tenant := uuid.New()
	p := auth.Principal{ActorID: uuid.New(), TenantID: tenant}
	return world{
		pool:    pool,
		store:   idempotency.New(database.NewTxManager(pool, nil, "platform_rw", false), lease),
		billing: database.NewTxManager(pool, nil, "billing_rw", false),
		tenant:  tenant,
		who:     p,
		scope:   idempotency.ScopeFor(p, "billing.invoices.create"),
	}
}

func (w world) req(key, body string) idempotency.Request {
	return idempotency.Request{Scope: w.scope, Key: key, Hash: []byte(body)}
}

// mutate is a handler: one write transaction, then a response.
func (w world) mutate(runs *atomic.Int32, label string) func(context.Context) (idempotency.Response, error) {
	return func(ctx context.Context) (idempotency.Response, error) {
		runs.Add(1)
		err := w.billing.WithinTx(ctx, database.Tenant(w.tenant), func(ctx context.Context) error {
			_, err := w.billing.Conn(ctx).Exec(ctx, `INSERT INTO billing.effects (tenant_id, key) VALUES ($1, $2)`, w.tenant, label)
			return err
		})
		if err != nil {
			return idempotency.Response{}, err
		}
		return idempotency.Response{Code: 201, Body: []byte(`{"id":"` + label + `"}`)}, nil
	}
}

func (w world) effects(t *testing.T) int {
	t.Helper()
	var n int
	if err := w.billing.ReadTx(context.Background(), database.Tenant(w.tenant), func(ctx context.Context) error {
		return w.billing.Conn(ctx).QueryRow(ctx, `SELECT count(*) FROM billing.effects`).Scan(&n)
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestARepeatedKeyReplaysTheStoredResponse(t *testing.T) {
	t.Parallel()
	w := newWorld(t, time.Minute)
	var runs atomic.Int32
	first, replayed, err := w.store.Do(context.Background(), w.req("k1", "body"), w.mutate(&runs, "inv_1"))
	if err != nil || replayed || first.Code != 201 {
		t.Fatalf("first: %+v %v %v", first, replayed, err)
	}
	again, replayed, err := w.store.Do(context.Background(), w.req("k1", "body"), w.mutate(&runs, "inv_2"))
	if err != nil || !replayed || again.Code != 201 || string(again.Body) != `{"id":"inv_1"}` {
		t.Fatalf("repeat: %+v %v %v, want the first response replayed", again, replayed, err)
	}
	if runs.Load() != 1 || w.effects(t) != 1 {
		t.Fatalf("ran %d times, %d effects; want 1 and 1", runs.Load(), w.effects(t))
	}
}

func TestAKeyReusedWithAnotherRequestIsRefused(t *testing.T) {
	t.Parallel()
	w := newWorld(t, time.Minute)
	var runs atomic.Int32
	if _, _, err := w.store.Do(context.Background(), w.req("k1", "a"), w.mutate(&runs, "x")); err != nil {
		t.Fatal(err)
	}
	_, _, err := w.store.Do(context.Background(), w.req("k1", "b"), w.mutate(&runs, "y"))
	if !errors.Is(err, apperr.ErrInvalidInput) || runs.Load() != 1 {
		t.Fatalf("got %v after %d runs, want invalid input and no second run", err, runs.Load())
	}
}

func TestTheSameKeyInAnotherScopeIsIndependent(t *testing.T) {
	t.Parallel()
	w := newWorld(t, time.Minute)
	var runs atomic.Int32
	_, _, _ = w.store.Do(context.Background(), w.req("k1", "a"), w.mutate(&runs, "x"))
	other := idempotency.Request{Scope: w.scope + ".other", Key: "k1", Hash: []byte("a")}
	if _, replayed, err := w.store.Do(context.Background(), other, w.mutate(&runs, "y")); err != nil || replayed {
		t.Fatalf("another operation with the same key: replayed=%v err=%v", replayed, err)
	}
}

func TestAConcurrentDuplicateIsInFlight(t *testing.T) {
	t.Parallel()
	w := newWorld(t, time.Minute)
	started, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, _, err := w.store.Do(context.Background(), w.req("k1", "a"), func(ctx context.Context) (idempotency.Response, error) {
			close(started)
			<-release
			return idempotency.Response{Code: 200}, nil
		})
		done <- err
	}()
	<-started
	_, _, err := w.store.Do(context.Background(), w.req("k1", "a"), func(context.Context) (idempotency.Response, error) {
		t.Error("the duplicate ran")
		return idempotency.Response{}, nil
	})
	if !errors.Is(err, apperr.ErrConflict) || !apperr.IsRetryable(err) {
		t.Fatalf("got %v, want a retryable in-flight conflict", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestAFailureBeforeCommitFreesTheKey(t *testing.T) {
	t.Parallel()
	w := newWorld(t, time.Minute)
	var runs atomic.Int32
	boom := errors.New("validation failed in the service")
	if _, _, err := w.store.Do(context.Background(), w.req("k1", "a"), func(context.Context) (idempotency.Response, error) {
		runs.Add(1)
		return idempotency.Response{}, boom
	}); !errors.Is(err, boom) {
		t.Fatalf("got %v", err)
	}
	if _, replayed, err := w.store.Do(context.Background(), w.req("k1", "a"), w.mutate(&runs, "x")); err != nil || replayed || runs.Load() != 2 {
		t.Fatalf("retry after a failure: replayed=%v err=%v runs=%d", replayed, err, runs.Load())
	}
}

func TestACommitWithoutAStoredResponseIsAConflict(t *testing.T) {
	t.Parallel()
	w := newWorld(t, time.Minute)
	var runs atomic.Int32
	// The mutation commits, then the handler fails before its response is
	// stored (a crash in between looks the same).
	_, _, err := w.store.Do(context.Background(), w.req("k1", "a"), func(ctx context.Context) (idempotency.Response, error) {
		if _, err := w.mutate(&runs, "x")(ctx); err != nil {
			return idempotency.Response{}, err
		}
		return idempotency.Response{}, errors.New("crashed after the commit")
	})
	if err == nil {
		t.Fatal("want the handler's error")
	}
	_, _, err = w.store.Do(context.Background(), w.req("k1", "a"), w.mutate(&runs, "y"))
	if !errors.Is(err, apperr.ErrConflict) || apperr.IsRetryable(err) || runs.Load() != 1 || w.effects(t) != 1 {
		t.Fatalf("got %v, runs %d, effects %d; want a permanent conflict and no second mutation", err, runs.Load(), w.effects(t))
	}
}

func TestADeadAttemptIsTakenOverAndCannotCommitLate(t *testing.T) {
	t.Parallel()
	w := newWorld(t, time.Minute)
	var runs atomic.Int32
	slowStarted, slowGo := make(chan struct{}), make(chan struct{})
	slowDone := make(chan error, 1)
	go func() { // attempt A: claims, then stalls past its lease before writing
		_, _, err := w.store.Do(context.Background(), w.req("k1", "a"), func(ctx context.Context) (idempotency.Response, error) {
			close(slowStarted)
			<-slowGo
			return w.mutate(&runs, "late")(ctx)
		})
		slowDone <- err
	}()
	<-slowStarted
	// A's lease expires (as if it stalled for longer than the lease).
	if _, err := w.pool.Exec(context.Background(), `SET ROLE platform_rw;
		UPDATE platform.idempotency SET locked_until = now() - interval '1 second' WHERE key = 'k1'; RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	// Attempt B finds the expired claim, takes it over, and commits.
	if resp, replayed, err := w.store.Do(context.Background(), w.req("k1", "a"), w.mutate(&runs, "b")); err != nil || replayed || resp.Code != 201 {
		t.Fatalf("takeover: %+v %v %v", resp, replayed, err)
	}
	close(slowGo) // A wakes up and tries to commit its mutation
	if err := <-slowDone; !errors.Is(err, apperr.ErrConflict) {
		t.Fatalf("the late attempt: %v, want its commit refused", err)
	}
	if got := w.effects(t); got != 1 {
		t.Fatalf("%d effects: the taken-over attempt's mutation committed too", got)
	}
	if resp, replayed, err := w.store.Do(context.Background(), w.req("k1", "a"), w.mutate(&runs, "c")); err != nil || !replayed || string(resp.Body) != `{"id":"b"}` {
		t.Fatalf("after both: %+v %v %v, want B's response replayed", resp, replayed, err)
	}
}
