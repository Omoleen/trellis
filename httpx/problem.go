package httpx

import (
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"strconv"

	"go.opentelemetry.io/otel/trace"

	"github.com/omoleen/trellis/apperr"
)

type Problem struct {
	Type    string                  `json:"type"`
	Title   string                  `json:"title"`
	Status  int                     `json:"status"`
	Detail  string                  `json:"detail,omitempty"`
	TraceID string                  `json:"trace_id,omitempty"`
	Errors  []apperr.FieldViolation `json:"errors,omitempty"`
}

// WriteError maps err onto an RFC 9457 problem response.
func WriteError(w http.ResponseWriter, r *http.Request, logger *slog.Logger, err error) {
	p := Problem{Type: "about:blank"}
	switch {
	case errors.Is(err, apperr.ErrInvalidInput):
		p.Status, p.Title = http.StatusBadRequest, "Invalid input"
		p.Detail = apperr.SafeMessage(err, "")
		p.Errors = apperr.Violations(err)
	case errors.Is(err, apperr.ErrUnauthenticated):
		p.Status, p.Title = http.StatusUnauthorized, "Unauthenticated"
		if w.Header().Get("WWW-Authenticate") == "" { // Authenticate sets a more specific challenge
			w.Header().Set("WWW-Authenticate", `Bearer`)
		}
	case errors.Is(err, apperr.ErrForbidden):
		p.Status, p.Title = http.StatusForbidden, "Permission denied"
	case errors.Is(err, apperr.ErrNotFound):
		p.Status, p.Title = http.StatusNotFound, "Not found"
		p.Detail = apperr.SafeMessage(err, "")
	case errors.Is(err, apperr.ErrConflict):
		p.Status, p.Title = http.StatusConflict, "Conflict"
		p.Detail = apperr.SafeMessage(err, "")
		if apperr.IsRetryable(err) {
			w.Header().Set("Retry-After", "1")
		}
	case errors.Is(err, apperr.ErrUnavailable):
		p.Status, p.Title = http.StatusServiceUnavailable, "Temporarily unavailable"
		w.Header().Set("Retry-After", "1")
	case errors.Is(err, apperr.ErrRateLimited):
		p.Status, p.Title = http.StatusTooManyRequests, "Too many requests"
		retry := 1
		if d, ok := apperr.RetryAfter(err); ok {
			retry = int(math.Ceil(d.Seconds()))
		}
		w.Header().Set("Retry-After", strconv.Itoa(retry))
	default:
		p.Status, p.Title = http.StatusInternalServerError, "Internal error"
		logger.ErrorContext(r.Context(), "unhandled error", "err", err)
	}
	if sc := trace.SpanContextFromContext(r.Context()); sc.HasTraceID() {
		p.TraceID = sc.TraceID().String()
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(p.Status)
	_ = json.NewEncoder(w).Encode(p) // the status line is already sent; nothing left to report to
}
