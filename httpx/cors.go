package httpx

import (
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

// CORSConfig lists who may call the API from a browser on another origin.
type CORSConfig struct {
	// Origins are exact origins ("https://app.example.com"). There is no
	// wildcard: requests carry credentials (Authorization, the cst cookie).
	Origins []string
	// AllowHeaders and ExposeHeaders add to the platform's own (for example
	// rpcx.CORSHeaders for Connect and gRPC-Web).
	AllowHeaders  []string
	ExposeHeaders []string
	MaxAge        time.Duration // preflight cache; default 2h
}

var (
	corsAllow  = []string{"Authorization", "Content-Type", "Idempotency-Key", ConsistencyHeader, "X-Request-ID", "Traceparent"}
	corsExpose = []string{ConsistencyHeader, "X-Request-ID", "Retry-After", "WWW-Authenticate"}
)

// CORS answers preflight requests and adds CORS headers for allowed origins.
// Requests from any other origin get no CORS headers, so the browser blocks
// them; same-origin and non-browser requests pass through unchanged.
func CORS(cfg CORSConfig) func(http.Handler) http.Handler {
	if slices.Contains(cfg.Origins, "*") {
		panic("httpx.CORS: list exact origins; a wildcard cannot be used with credentials")
	}
	if cfg.MaxAge <= 0 {
		cfg.MaxAge = 2 * time.Hour
	}
	allow := strings.Join(append(slices.Clone(corsAllow), cfg.AllowHeaders...), ", ")
	expose := strings.Join(append(slices.Clone(corsExpose), cfg.ExposeHeaders...), ", ")
	maxAge := strconv.Itoa(int(cfg.MaxAge.Seconds()))
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			origin := r.Header.Get("Origin")
			if origin == "" {
				next.ServeHTTP(w, r)
				return
			}
			w.Header().Add("Vary", "Origin")
			if !slices.Contains(cfg.Origins, origin) {
				if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
					w.WriteHeader(http.StatusNoContent) // a refused preflight: no CORS headers
					return
				}
				next.ServeHTTP(w, r)
				return
			}
			h := w.Header()
			h.Set("Access-Control-Allow-Origin", origin)
			h.Set("Access-Control-Allow-Credentials", "true")
			if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
				h.Add("Vary", "Access-Control-Request-Method")
				h.Add("Vary", "Access-Control-Request-Headers")
				h.Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE")
				h.Set("Access-Control-Allow-Headers", allow)
				h.Set("Access-Control-Max-Age", maxAge)
				w.WriteHeader(http.StatusNoContent)
				return
			}
			h.Set("Access-Control-Expose-Headers", expose)
			next.ServeHTTP(w, r)
		})
	}
}
