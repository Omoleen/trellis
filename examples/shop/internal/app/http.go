package app

import (
	"context"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/httpx"
	"github.com/omoleen/trellis/module"
	"github.com/omoleen/trellis/ratelimit"
	ratelimitmemory "github.com/omoleen/trellis/ratelimit/memory"
	"github.com/omoleen/trellis/timeutil"
)

// Router builds the HTTP handler in the middleware order of BASE §8.2.
func Router(ctx context.Context, i *Infra, mods []module.Module) (http.Handler, error) {
	verifier, err := auth.NewVerifier(ctx, i.Config.OIDCIssuer, i.Config.APIAudience, i.Logger)
	if err != nil {
		return nil, err
	}
	trusted := i.Config.TrustedProxies()
	limiter := ratelimitmemory.New(100_000, func() int { return i.Instances.Live("api") }, timeutil.System{})
	rule := ratelimit.Rule{Rate: i.Config.RateLimitRPS, Burst: i.Config.RateLimitBurst}
	classify := func(r *http.Request) (string, ratelimit.Rule, bool) {
		if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" {
			return "", ratelimit.Rule{}, false
		}
		return r.Method, rule, true
	}

	mux := chi.NewRouter()
	mux.Use(
		httpx.Recover(i.Logger),
		func(next http.Handler) http.Handler {
			// Named by method until routing; httpx.Router renames it after the route.
			return otelhttp.NewHandler(next, "http", otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
				return r.Method
			}))
		},
		httpx.RequestID(func(*http.Request) bool { return false }), // no caller is trusted to choose request IDs yet
		httpx.AccessLog(i.Logger),
		httpx.CORS(httpx.CORSConfig{Origins: i.Config.CORSOrigins}),
		httpx.Consistency,
		httpx.Authenticate(verifier, i.Logger),
		ratelimit.HTTP(limiter, classify, trusted, i.Logger),
	)
	rt := httpx.NewRouter(mux, i.Logger)
	rt.Handle("GET", "/healthz", auth.Public(), http.HandlerFunc(httpx.Healthz))
	rt.Handle("GET", "/readyz", auth.Public(), httpx.Readyz(i.Logger, 2*time.Second,
		httpx.ReadinessCheck{Name: "postgres", Ping: i.DB.Ping}))
	for _, m := range mods {
		if hm, ok := m.(module.HTTPModule); ok {
			hm.MountHTTP(rt)
		}
	}
	return mux, nil
}
