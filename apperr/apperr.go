package apperr

import (
	"errors"
	"strings"
	"time"
)

var (
	ErrInvalidInput    = errors.New("invalid input")
	ErrUnauthenticated = errors.New("unauthenticated")
	ErrForbidden       = errors.New("forbidden")
	ErrNotFound        = errors.New("not found")
	ErrConflict        = errors.New("conflict")
	ErrUnavailable     = errors.New("unavailable")  // transient; the caller may retry
	ErrRateLimited     = errors.New("rate limited") // the caller may retry after RetryAfter
)

type FieldViolation struct {
	Field       string `json:"field"`
	Description string `json:"description"`
}

// Error wraps one kind with a caller-safe message, optional field violations,
// a retry hint, and an internal cause that is only logged.
type Error struct {
	Kind       error
	Message    string
	Fields     []FieldViolation
	Retryable  bool
	RetryAfter time.Duration // set for rate limits: when a retry can succeed
	Cause      error
}

func (e *Error) Error() string {
	var b strings.Builder
	b.WriteString(e.Kind.Error())
	if e.Message != "" {
		b.WriteString(": " + e.Message)
	}
	if e.Cause != nil {
		b.WriteString(": " + e.Cause.Error())
	}
	return b.String()
}

func (e *Error) Unwrap() []error {
	if e.Cause == nil {
		return []error{e.Kind}
	}
	return []error{e.Kind, e.Cause}
}

func Invalid(msg string, fields ...FieldViolation) error {
	return &Error{Kind: ErrInvalidInput, Message: msg, Fields: fields}
}
func Forbidden(msg string) error { return &Error{Kind: ErrForbidden, Message: msg} }
func NotFound(msg string) error  { return &Error{Kind: ErrNotFound, Message: msg} }
func Conflict(msg string) error  { return &Error{Kind: ErrConflict, Message: msg} }

// InFlight reports a duplicate of a request that is still running.
func InFlight(msg string) error { return &Error{Kind: ErrConflict, Message: msg, Retryable: true} }

// Stale reports a lost race: another writer changed the row first. Retrying
// with fresh state can succeed.
func Stale(msg string) error { return &Error{Kind: ErrConflict, Message: msg, Retryable: true} }

// RateLimited reports a spent rate limit; a retry after retryAfter can succeed.
func RateLimited(retryAfter time.Duration) error {
	return &Error{Kind: ErrRateLimited, Message: "rate limit exceeded", Retryable: true, RetryAfter: retryAfter}
}

// RetryAfter returns how long the caller should wait, if err says.
func RetryAfter(err error) (time.Duration, bool) {
	var e *Error
	if errors.As(err, &e) && e.RetryAfter > 0 {
		return e.RetryAfter, true
	}
	return 0, false
}

func Unavailable(msg string, cause error) error {
	return &Error{Kind: ErrUnavailable, Message: msg, Retryable: true, Cause: cause}
}

// SafeMessage returns the caller-safe message carried by err, or fallback.
func SafeMessage(err error, fallback string) string {
	var e *Error
	if errors.As(err, &e) && e.Message != "" {
		return e.Message
	}
	return fallback
}

func Violations(err error) []FieldViolation {
	var e *Error
	if errors.As(err, &e) {
		return e.Fields
	}
	return nil
}

func IsRetryable(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Retryable
}
