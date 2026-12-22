package httpx

import (
	"context"
	"log/slog"
	"net/http"
	"strings"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/observability"
)

// TokenVerifier is what Authenticate needs from auth.Verifier.
type TokenVerifier interface {
	Verify(ctx context.Context, raw string) (auth.Principal, error)
}

// Authenticate verifies the bearer token, if any (A2). With no Authorization
// header the request continues without a principal, and the route's policy
// decides. A header that fails verification is a 401 with
// error="invalid_token". On success the principal and its tenant and actor
// IDs go onto the request context and every log line.
func Authenticate(v TokenVerifier, logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			header := r.Header.Get("Authorization")
			if header == "" {
				next.ServeHTTP(w, r)
				return
			}
			scheme, raw, ok := strings.Cut(header, " ")
			var p auth.Principal
			err := auth.ErrInvalidToken
			if ok && strings.EqualFold(scheme, "Bearer") && raw != "" {
				p, err = v.Verify(r.Context(), raw)
			}
			if err != nil {
				w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
				WriteError(w, r, logger, apperr.ErrUnauthenticated)
				return
			}
			ctx := auth.WithPrincipal(r.Context(), p)
			ctx = observability.WithLogAttrs(ctx,
				slog.String("tenant_id", p.TenantID.String()),
				slog.String("actor_id", p.ActorID.String()))
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}
