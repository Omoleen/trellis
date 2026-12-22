package rpcx

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/sony/gobreaker/v2"
)

type CallPolicy struct {
	Timeout     time.Duration // per attempt; required
	MaxRetries  int
	BaseBackoff time.Duration
	Idempotent  bool // a read, or a mutation the server deduplicates by idempotency key
}

func (p CallPolicy) validate() error {
	if p.Timeout <= 0 {
		return errors.New("rpcx: CallPolicy.Timeout must be positive")
	}
	if p.MaxRetries < 0 || p.BaseBackoff < 0 {
		return errors.New("rpcx: CallPolicy.MaxRetries and BaseBackoff must not be negative")
	}
	return nil
}

var errCallerGone = errors.New("rpcx: caller cancelled")

type ResilientClient[T any] struct {
	stub    T
	breaker *gobreaker.TwoStepCircuitBreaker[any]
}

func NewResilientClient[T any](stub T, name string, maxFailures uint32, openTimeout time.Duration) *ResilientClient[T] {
	cb := gobreaker.NewTwoStepCircuitBreaker[any](gobreaker.Settings{
		Name:    name,
		Timeout: openTimeout,
		ReadyToTrip: func(c gobreaker.Counts) bool {
			return c.ConsecutiveFailures >= maxFailures
		},
		// Only transport failures count; NotFound, InvalidArgument, ... mean the dependency is healthy.
		IsSuccessful: func(err error) bool { return err == nil || !transportFailure(connect.CodeOf(err)) },
		// A caller that gave up says nothing about the dependency.
		IsExcluded: func(err error) bool { return errors.Is(err, errCallerGone) },
	})
	return &ResilientClient[T]{stub: stub, breaker: cb}
}

// Invoke runs rpc with a per-attempt deadline and retries idempotent calls on
// transient codes. Headers and trace propagation come from client interceptors.
func Invoke[T, Req, Resp any](
	ctx context.Context,
	rc *ResilientClient[T],
	policy CallPolicy,
	rpc func(callCtx context.Context, stub T, req Req) (Resp, error),
	req Req,
) (Resp, error) {
	var zero Resp
	if err := policy.validate(); err != nil {
		return zero, err
	}
	attempts := 1
	if policy.Idempotent {
		attempts += policy.MaxRetries
	}
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			if err := sleep(ctx, policy.BaseBackoff<<(attempt-1)); err != nil {
				return zero, err
			}
		}
		done, err := rc.breaker.Allow()
		if err != nil {
			return zero, connect.NewError(connect.CodeUnavailable, "circuit open")
		}
		callCtx, cancel := context.WithTimeout(ctx, policy.Timeout)
		resp, callErr := rpc(callCtx, rc.stub, req)
		cancel()
		if ctx.Err() != nil {
			done(errCallerGone)
			return zero, ctx.Err()
		}
		done(callErr)
		if callErr == nil {
			return resp, nil
		}
		lastErr = callErr
		if !policy.Idempotent || !retryable(connect.CodeOf(callErr)) {
			break
		}
	}
	return zero, lastErr
}

func transportFailure(c connect.Code) bool {
	return c == connect.CodeUnavailable || c == connect.CodeDeadlineExceeded || c == connect.CodeResourceExhausted
}

func retryable(c connect.Code) bool { return transportFailure(c) || c == connect.CodeAborted }

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
