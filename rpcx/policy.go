package rpcx

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"

	"connectrpc.com/connect/v2"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/httpx"
	"github.com/omoleen/trellis/observability"
)

// Policies maps a procedure ("/billing.v1.InvoiceService/GetInvoice") to its policy.
type Policies map[string]auth.Policy

// Guard authenticates the call and checks its procedure's policy, once per
// call, for every stream type (A1, A2, G1). It reads the bearer token from
// the request headers, which for WebSocket clients arrive in the first
// message. A procedure with no policy is denied (CheckPolicies also refuses
// to start).
func Guard(v httpx.TokenVerifier, policies Policies, logger *slog.Logger) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			policy, ok := policies[spec.Procedure]
			if !ok {
				return connect.NewError(connect.CodePermissionDenied, "permission denied")
			}
			var principal *auth.Principal
			if info, ok := connect.CallInfoForServerContext(ctx); ok {
				if header := info.RequestHeader().Get("Authorization"); header != "" {
					scheme, raw, found := strings.Cut(header, " ")
					if !found || !strings.EqualFold(scheme, "Bearer") || raw == "" {
						return connect.NewError(connect.CodeUnauthenticated, "invalid token")
					}
					p, err := v.Verify(ctx, raw)
					if err != nil {
						return connect.NewError(connect.CodeUnauthenticated, "invalid token")
					}
					principal = &p
					ctx = auth.WithPrincipal(ctx, p)
					ctx = observability.WithLogAttrs(ctx,
						slog.String("tenant_id", p.TenantID.String()),
						slog.String("actor_id", p.ActorID.String()))
				}
			}
			if err := policy.Check(principal); err != nil {
				return ToConnectError(ctx, logger, err)
			}
			return next(ctx, spec, stream)
		}
	}
}

// Errors maps every error a handler returns through ToConnectError (E2), so a
// raw database error never reaches a client.
func Errors(logger *slog.Logger) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			return ToConnectError(ctx, logger, next(ctx, spec, stream))
		}
	}
}

// CheckPolicies fails startup if any registered procedure has no valid policy.
func CheckPolicies(server *connect.Server, policies Policies) error {
	var missing []string
	for spec := range server.Specs() {
		if p, ok := policies[spec.Procedure]; !ok || !p.Valid() {
			missing = append(missing, spec.Procedure)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return fmt.Errorf("rpcx: procedures without a policy: %v", missing)
	}
	return nil
}
