package apperr_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/omoleen/trellis/apperr"
)

func TestKindsAndMessages(t *testing.T) {
	t.Parallel()
	cause := errors.New("pq: duplicate key")
	cases := []struct {
		name      string
		err       error
		kind      error
		safe      string
		retryable bool
	}{
		{"invalid", apperr.Invalid("bad request", apperr.FieldViolation{Field: "currency", Description: "ISO code"}), apperr.ErrInvalidInput, "bad request", false},
		{"forbidden", apperr.Forbidden("permission denied"), apperr.ErrForbidden, "permission denied", false},
		{"not found", apperr.NotFound("invoice not found"), apperr.ErrNotFound, "invoice not found", false},
		{"conflict is permanent", apperr.Conflict("a paid invoice cannot be voided"), apperr.ErrConflict, "a paid invoice cannot be voided", false},
		{"stale is retryable", apperr.Stale("invoice was modified"), apperr.ErrConflict, "invoice was modified", true},
		{"in flight is retryable", apperr.InFlight("still running"), apperr.ErrConflict, "still running", true},
		{"unavailable is retryable", apperr.Unavailable("", cause), apperr.ErrUnavailable, "fallback", true},
		{"wrapped keeps its kind", fmt.Errorf("create invoice: %w", apperr.NotFound("customer not found")), apperr.ErrNotFound, "customer not found", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			if !errors.Is(c.err, c.kind) {
				t.Fatalf("errors.Is(%v, %v) = false", c.err, c.kind)
			}
			if got := apperr.SafeMessage(c.err, "fallback"); got != c.safe {
				t.Fatalf("SafeMessage = %q, want %q", got, c.safe)
			}
			if got := apperr.IsRetryable(c.err); got != c.retryable {
				t.Fatalf("IsRetryable = %v, want %v", got, c.retryable)
			}
		})
	}
}

func TestCauseIsInternal(t *testing.T) {
	t.Parallel()
	cause := errors.New("connection refused")
	err := &apperr.Error{Kind: apperr.ErrUnavailable, Message: "try again", Cause: cause}
	if !errors.Is(err, cause) {
		t.Fatal("cause must stay reachable for logging")
	}
	if got := apperr.SafeMessage(err, ""); got != "try again" {
		t.Fatalf("SafeMessage leaked or lost: %q", got)
	}
}

func TestViolations(t *testing.T) {
	t.Parallel()
	err := apperr.Invalid("invalid request",
		apperr.FieldViolation{Field: "lines", Description: "must not be empty"},
		apperr.FieldViolation{Field: "due_date", Description: "must be after today"})
	if got := apperr.Violations(fmt.Errorf("wrap: %w", err)); len(got) != 2 || got[1].Field != "due_date" {
		t.Fatalf("Violations = %+v", got)
	}
	if got := apperr.Violations(errors.New("plain")); got != nil {
		t.Fatalf("plain error has violations: %+v", got)
	}
}

func TestErrorTextForLogs(t *testing.T) {
	t.Parallel()
	cases := []struct {
		err  error
		want string
	}{
		{apperr.NotFound("invoice not found"), "not found: invoice not found"},
		{&apperr.Error{Kind: apperr.ErrConflict}, "conflict"},
		{apperr.Unavailable("try again", errors.New("dial tcp: refused")), "unavailable: try again: dial tcp: refused"},
	}
	for _, c := range cases {
		if got := c.err.Error(); got != c.want {
			t.Errorf("Error() = %q, want %q", got, c.want)
		}
	}
}

func TestRateLimitedCarriesWhenToRetry(t *testing.T) {
	t.Parallel()
	err := fmt.Errorf("wrapped: %w", apperr.RateLimited(1500*time.Millisecond))
	if !errors.Is(err, apperr.ErrRateLimited) || !apperr.IsRetryable(err) {
		t.Fatalf("kind/retryable wrong: %v", err)
	}
	if d, ok := apperr.RetryAfter(err); !ok || d != 1500*time.Millisecond {
		t.Fatalf("RetryAfter = %s, %v", d, ok)
	}
	if _, ok := apperr.RetryAfter(apperr.NotFound("x")); ok {
		t.Fatal("RetryAfter set on an error without one")
	}
}
