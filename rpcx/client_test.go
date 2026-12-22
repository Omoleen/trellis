package rpcx_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/rpcx"
)

type stub struct{}

// script returns the given errors in order, then success.
func script(errs ...error) (func(context.Context, stub, string) (string, error), *int) {
	calls := 0
	return func(context.Context, stub, string) (string, error) {
		calls++
		if calls <= len(errs) {
			return "", errs[calls-1]
		}
		return "ok", nil
	}, &calls
}

var (
	unavailable = connect.NewError(connect.CodeUnavailable, "down")
	notFound    = connect.NewError(connect.CodeNotFound, "nope")
	read        = rpcx.CallPolicy{Timeout: time.Second, MaxRetries: 2, BaseBackoff: time.Millisecond, Idempotent: true}
)

func TestInvokeRetriesIdempotentCallsOnTransientCodes(t *testing.T) {
	t.Parallel()
	rc := rpcx.NewResilientClient(stub{}, "t", 10, time.Minute)
	rpc, calls := script(unavailable, unavailable)
	if got, err := rpcx.Invoke(context.Background(), rc, read, rpc, "x"); err != nil || got != "ok" || *calls != 3 {
		t.Fatalf("got %q, %v after %d calls; want ok after 3", got, err, *calls)
	}
}

func TestInvokeDoesNotRetry(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		policy rpcx.CallPolicy
		err    error
	}{
		"a business error":                      {read, notFound},
		"a mutation without an idempotency key": {rpcx.CallPolicy{Timeout: time.Second, MaxRetries: 2}, unavailable},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rc := rpcx.NewResilientClient(stub{}, "t", 10, time.Minute)
			rpc, calls := script(c.err, c.err, c.err)
			if _, err := rpcx.Invoke(context.Background(), rc, c.policy, rpc, "x"); !errors.Is(err, c.err) || *calls != 1 {
				t.Fatalf("err %v after %d calls; want the error after 1", err, *calls)
			}
		})
	}
}

func TestBreakerOpensOnTransportFailuresOnly(t *testing.T) {
	t.Parallel()
	once := rpcx.CallPolicy{Timeout: time.Second}
	rc := rpcx.NewResilientClient(stub{}, "t", 2, time.Minute)
	for range 5 { // business answers: the dependency is healthy
		rpc, _ := script(notFound)
		_, _ = rpcx.Invoke(context.Background(), rc, once, rpc, "x")
	}
	for range 2 {
		rpc, _ := script(unavailable)
		_, _ = rpcx.Invoke(context.Background(), rc, once, rpc, "x")
	}
	rpc, calls := script()
	_, err := rpcx.Invoke(context.Background(), rc, once, rpc, "x")
	if connect.CodeOf(err) != connect.CodeUnavailable || *calls != 0 {
		t.Fatalf("after 2 transport failures: err %v, %d calls; want the circuit open", err, *calls)
	}
}

func TestCallerCancellationDoesNotTripTheBreaker(t *testing.T) {
	t.Parallel()
	once := rpcx.CallPolicy{Timeout: time.Second}
	rc := rpcx.NewResilientClient(stub{}, "t", 1, time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	_, err := rpcx.Invoke(ctx, rc, once, func(context.Context, stub, string) (string, error) {
		cancel()
		return "", unavailable
	}, "x")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	rpc, calls := script()
	if _, err := rpcx.Invoke(context.Background(), rc, once, rpc, "x"); err != nil || *calls != 1 {
		t.Fatalf("breaker tripped by a caller that gave up: %v", err)
	}
}

func TestInvokeAppliesThePerAttemptTimeout(t *testing.T) {
	t.Parallel()
	rc := rpcx.NewResilientClient(stub{}, "t", 10, time.Minute)
	p := rpcx.CallPolicy{Timeout: 20 * time.Millisecond}
	var deadline time.Time
	_, _ = rpcx.Invoke(context.Background(), rc, p, func(ctx context.Context, _ stub, _ string) (string, error) {
		deadline, _ = ctx.Deadline()
		return "ok", nil
	}, "x")
	if until := time.Until(deadline); deadline.IsZero() || until > 20*time.Millisecond {
		t.Fatalf("attempt deadline %v from now, want at most 20ms", until)
	}
}

func TestInvokeRejectsInvalidPolicies(t *testing.T) {
	t.Parallel()
	rc := rpcx.NewResilientClient(stub{}, "t", 10, time.Minute)
	rpc, calls := script()
	for _, p := range []rpcx.CallPolicy{{}, {Timeout: time.Second, MaxRetries: -1}, {Timeout: time.Second, BaseBackoff: -1}} {
		if _, err := rpcx.Invoke(context.Background(), rc, p, rpc, "x"); err == nil {
			t.Errorf("policy %+v accepted", p)
		}
	}
	if *calls != 0 {
		t.Fatal("an invalid policy still made the call")
	}
}

func TestBackoffStopsWhenTheCallerLeaves(t *testing.T) {
	t.Parallel()
	rc := rpcx.NewResilientClient(stub{}, "t", 10, time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	slow := rpcx.CallPolicy{Timeout: time.Second, MaxRetries: 3, BaseBackoff: time.Hour, Idempotent: true}
	rpc, _ := script(unavailable, unavailable)
	start := time.Now()
	if _, err := rpcx.Invoke(ctx, rc, slow, rpc, "x"); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Second {
		t.Fatalf("got %v after %s", err, time.Since(start))
	}
}

func TestToDomainError(t *testing.T) {
	t.Parallel()
	cases := []struct {
		code      connect.Code
		kind      error
		retryable bool
	}{
		{connect.CodeInvalidArgument, apperr.ErrInvalidInput, false},
		{connect.CodePermissionDenied, apperr.ErrForbidden, false},
		{connect.CodeNotFound, apperr.ErrNotFound, false},
		{connect.CodeFailedPrecondition, apperr.ErrConflict, false},
		{connect.CodeAlreadyExists, apperr.ErrConflict, false},
		{connect.CodeAborted, apperr.ErrConflict, true},
		{connect.CodeUnavailable, apperr.ErrUnavailable, true},
		{connect.CodeResourceExhausted, apperr.ErrUnavailable, true},
		{connect.CodeDeadlineExceeded, apperr.ErrUnavailable, true},
	}
	for _, c := range cases {
		remote := connect.NewError(c.code, "downstream detail: row 42 locked")
		err := rpcx.ToDomainError(remote)
		if !errors.Is(err, c.kind) || apperr.IsRetryable(err) != c.retryable {
			t.Errorf("%v: got %v (retryable %v)", c.code, err, apperr.IsRetryable(err))
		}
		if apperr.SafeMessage(err, "") != "" {
			t.Errorf("%v: downstream message became a safe message", c.code)
		}
	}
	unauth := connect.NewError(connect.CodeUnauthenticated, "bad service credentials")
	if got := rpcx.ToDomainError(unauth); !errors.Is(got, unauth) || apperr.SafeMessage(got, "") != "" {
		t.Errorf("our own credentials failing is an internal error, got %v", got)
	}
	plain := errors.New("dial tcp: refused")
	if !errors.Is(rpcx.ToDomainError(plain), plain) || rpcx.ToDomainError(nil) != nil {
		t.Error("non-Connect errors must pass through")
	}
}
