package httpx

import (
	"fmt"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/omoleen/trellis/auth"
)

// Router wraps chi so every route carries an auth.Policy.
type Router struct {
	mux    chi.Router
	logger *slog.Logger
}

func NewRouter(mux chi.Router, logger *slog.Logger) Router {
	return Router{mux: mux, logger: logger}
}

func (rt Router) Handle(method, pattern string, policy auth.Policy, h http.Handler) {
	if !policy.Valid() {
		panic(fmt.Sprintf("httpx: %s %s registered without a policy", method, pattern))
	}
	rt.mux.Method(method, pattern, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var principal *auth.Principal
		if p, ok := auth.PrincipalFromContext(r.Context()); ok {
			principal = &p
		}
		// The span was started before routing: name it after the route now,
		// "GET /v1/invoices/{id}", never the raw path (unbounded cardinality).
		route := chi.RouteContext(r.Context()).RoutePattern()
		span := trace.SpanFromContext(r.Context())
		span.SetName(method + " " + route)
		span.SetAttributes(attribute.String("http.route", route))
		if err := policy.Check(principal); err != nil {
			WriteError(w, r, rt.logger, err)
			return
		}
		h.ServeHTTP(w, r)
	}))
}

func (rt Router) Route(pattern string, fn func(Router)) {
	rt.mux.Route(pattern, func(sub chi.Router) { fn(Router{mux: sub, logger: rt.logger}) })
}
