package httpx_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/httpx"
)

func logger(buf *bytes.Buffer) *slog.Logger { return slog.New(slog.NewJSONHandler(buf, nil)) }

func problem(t *testing.T, rec *httptest.ResponseRecorder) httpx.Problem {
	t.Helper()
	if ct := rec.Header().Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("Content-Type = %q", ct)
	}
	var p httpx.Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatal(err)
	}
	if p.Status != rec.Code || p.Type != "about:blank" {
		t.Fatalf("body status %d / type %q, response %d", p.Status, p.Type, rec.Code)
	}
	return p
}

func TestWriteErrorMapsEveryKind(t *testing.T) {
	t.Parallel()
	cases := []struct {
		err        error
		status     int
		detail     string
		retryAfter bool
	}{
		{apperr.Invalid("bad request", apperr.FieldViolation{Field: "currency", Description: "ISO code"}), 400, "bad request", false},
		{apperr.ErrUnauthenticated, 401, "", false},
		{apperr.Forbidden("not yours"), 403, "", false}, // the reason is not disclosed
		{apperr.NotFound("invoice not found"), 404, "invoice not found", false},
		{apperr.Conflict("a paid invoice cannot be voided"), 409, "a paid invoice cannot be voided", false},
		{apperr.Stale("invoice was modified"), 409, "invoice was modified", true},
		{apperr.Unavailable("try later", errors.New("dial tcp")), 503, "", true},
		{fmt.Errorf("wrapped: %w", apperr.NotFound("customer not found")), 404, "customer not found", false},
		{apperr.RateLimited(2300 * time.Millisecond), 429, "", true},
	}
	for _, c := range cases {
		t.Run(fmt.Sprint(c.status, c.err), func(t *testing.T) {
			t.Parallel()
			rec := httptest.NewRecorder()
			httpx.WriteError(rec, httptest.NewRequest("GET", "/", nil), discard, c.err)
			if rec.Code != c.status {
				t.Fatalf("status %d, want %d", rec.Code, c.status)
			}
			p := problem(t, rec)
			if p.Detail != c.detail {
				t.Fatalf("detail %q, want %q", p.Detail, c.detail)
			}
			if got := rec.Header().Get("Retry-After") != ""; got != c.retryAfter {
				t.Fatalf("Retry-After present = %v, want %v", got, c.retryAfter)
			}
		})
	}
}

func TestWriteErrorFieldViolations(t *testing.T) {
	t.Parallel()
	rec := httptest.NewRecorder()
	httpx.WriteError(rec, httptest.NewRequest("POST", "/", nil), discard,
		apperr.Invalid("invalid request", apperr.FieldViolation{Field: "lines", Description: "must not be empty"}))
	p := problem(t, rec)
	if len(p.Errors) != 1 || p.Errors[0].Field != "lines" {
		t.Fatalf("errors = %+v", p.Errors)
	}
}

func TestWriteErrorUnauthenticatedChallenge(t *testing.T) {
	t.Parallel()
	rec := httptest.NewRecorder()
	httpx.WriteError(rec, httptest.NewRequest("GET", "/", nil), discard, apperr.ErrUnauthenticated)
	if got := rec.Header().Get("WWW-Authenticate"); got != "Bearer" {
		t.Fatalf("WWW-Authenticate = %q, want Bearer", got)
	}
	// A more specific challenge set earlier is kept.
	rec = httptest.NewRecorder()
	rec.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
	httpx.WriteError(rec, httptest.NewRequest("GET", "/", nil), discard, apperr.ErrUnauthenticated)
	if got := rec.Header().Get("WWW-Authenticate"); got != `Bearer error="invalid_token"` {
		t.Fatalf("WWW-Authenticate = %q", got)
	}
}

func TestWriteErrorHidesUnknownErrorsAndLogsThem(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	rec := httptest.NewRecorder()
	httpx.WriteError(rec, httptest.NewRequest("GET", "/", nil), logger(&logs), errors.New(`pq: relation "billing.secret" does not exist`))
	p := problem(t, rec)
	if rec.Code != 500 || p.Detail != "" || strings.Contains(rec.Body.String(), "billing.secret") {
		t.Fatalf("500 leaked internals: %s", rec.Body.String())
	}
	if !strings.Contains(logs.String(), "billing.secret") || !strings.Contains(logs.String(), `"level":"ERROR"`) {
		t.Fatalf("internal error not logged: %s", logs.String())
	}
}

func TestErrorsMapOnlyThroughWriteError(t *testing.T) {
	t.Parallel()
	// Known kinds are not logged as errors: they are the caller's problem (O4).
	var logs bytes.Buffer
	httpx.WriteError(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil), logger(&logs), apperr.NotFound("x"))
	if logs.Len() != 0 {
		t.Fatalf("a 404 was logged: %s", logs.String())
	}
}

func TestRateLimitRetryAfterRoundsUp(t *testing.T) {
	t.Parallel()
	rec := httptest.NewRecorder()
	httpx.WriteError(rec, httptest.NewRequest("GET", "/", nil), discard, apperr.RateLimited(2300*time.Millisecond))
	if got := rec.Header().Get("Retry-After"); got != "3" {
		t.Fatalf("Retry-After = %q, want 3 (never earlier than the limiter allows)", got)
	}
}
