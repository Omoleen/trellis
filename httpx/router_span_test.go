package httpx_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/httpx"
)

// The HTTP span starts before routing; the router names it after the
// matched route, not the raw path, so traces group by operation.
func TestTheRequestSpanIsNamedAfterTheRoute(t *testing.T) {
	t.Parallel()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	mux := chi.NewRouter()
	mux.Use(func(next http.Handler) http.Handler {
		return otelhttp.NewHandler(next, "http", otelhttp.WithTracerProvider(tp))
	})
	httpx.NewRouter(mux, slog.New(slog.DiscardHandler)).Handle("GET", "/v1/invoices/{id}", auth.Public(),
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	mux.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), "GET", "/v1/invoices/123", nil))
	spans := rec.Ended()
	if len(spans) != 1 || spans[0].Name() != "GET /v1/invoices/{id}" {
		t.Fatalf("spans = %v, want one named GET /v1/invoices/{id}", spans)
	}
	var route string
	for _, a := range spans[0].Attributes() {
		if a.Key == "http.route" {
			route = a.Value.AsString()
		}
	}
	if route != "/v1/invoices/{id}" {
		t.Fatalf("http.route = %q", route)
	}
}
