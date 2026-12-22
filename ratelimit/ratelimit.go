// Package ratelimit limits calls per caller and operation class (§9.2).
package ratelimit

import (
	"context"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/httpx"
)

// Rule is a global limit: Rate calls per second, bursts up to Burst.
type Rule struct {
	Rate  float64
	Burst int
}

type Decision struct {
	Allowed    bool
	Limit      int           // the burst size this caller has
	Remaining  int           // calls left now
	Reset      time.Duration // until the bucket is full again
	RetryAfter time.Duration // when denied: until this call could succeed
}

// Limiter is implemented by each RATELIMIT_BACKEND driver. cost is the
// call's weight (an expensive MCP tool costs more than 1).
type Limiter interface {
	Allow(ctx context.Context, key string, rule Rule, cost int) (Decision, error)
}

// Key is the caller's bucket for one operation class: tenant and client (or
// actor) when authenticated, the client IP otherwise.
func Key(p *auth.Principal, class, clientIP string) string {
	if p == nil {
		return "ip:" + clientIP + ":" + class
	}
	who := p.ClientID
	if who == "" {
		who = p.ActorID.String()
	}
	return "t:" + p.TenantID.String() + ":" + who + ":" + class
}

// ClientIP is the caller's address. X-Forwarded-For is believed only when the
// request came through a trusted proxy, and only as far back as the last
// address that is not itself a trusted proxy.
func ClientIP(r *http.Request, trusted []netip.Prefix) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	peer, err := netip.ParseAddr(host)
	if err != nil || !within(peer.Unmap(), trusted) {
		return host
	}
	hops := strings.Split(r.Header.Get("X-Forwarded-For"), ",")
	for i := len(hops) - 1; i >= 0; i-- {
		ip, err := netip.ParseAddr(strings.TrimSpace(hops[i]))
		if err != nil {
			return host // a malformed header: trust only the peer
		}
		if !within(ip.Unmap(), trusted) {
			return ip.Unmap().String()
		}
	}
	return host
}

func within(ip netip.Addr, prefixes []netip.Prefix) bool {
	for _, p := range prefixes {
		if p.Contains(ip) {
			return true
		}
	}
	return false
}

// Class names a route's operation class and its rule; ok=false exempts it
// (health checks).
type Class func(r *http.Request) (class string, rule Rule, ok bool)

// HTTP limits requests. It runs after authentication, so authenticated
// callers get their own bucket. A limiter error lets the request through
// (fail open); mutating MCP tools choose fail-closed in the mcpx module.
func HTTP(l Limiter, classify Class, trusted []netip.Prefix, logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			class, rule, ok := classify(r)
			if !ok {
				next.ServeHTTP(w, r)
				return
			}
			var principal *auth.Principal
			if p, ok := auth.PrincipalFromContext(r.Context()); ok {
				principal = &p
			}
			d, err := l.Allow(r.Context(), Key(principal, class, ClientIP(r, trusted)), rule, 1)
			if err != nil {
				logger.WarnContext(r.Context(), "rate limiter unavailable; allowing", "err", err)
				next.ServeHTTP(w, r)
				return
			}
			h := w.Header()
			h.Set("RateLimit-Limit", strconv.Itoa(d.Limit))
			h.Set("RateLimit-Remaining", strconv.Itoa(d.Remaining))
			h.Set("RateLimit-Reset", strconv.Itoa(int(math.Ceil(d.Reset.Seconds()))))
			if !d.Allowed {
				httpx.WriteError(w, r, logger, apperr.RateLimited(d.RetryAfter))
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
