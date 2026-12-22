package auth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/google/uuid"
)

var ErrInvalidToken = errors.New("invalid token")

type Verifier struct {
	keys     *oidc.IDTokenVerifier
	audience string
	logger   *slog.Logger
}

// NewVerifier verifies JWT access tokens from issuer for one audience.
func NewVerifier(ctx context.Context, issuer, audience string, logger *slog.Logger) (*Verifier, error) {
	provider, err := oidc.NewProvider(ctx, issuer)
	if err != nil {
		return nil, fmt.Errorf("oidc discovery: %w", err)
	}
	keys := provider.Verifier(&oidc.Config{
		SkipClientIDCheck:    true, // audience is checked below against the resource URI
		SupportedSigningAlgs: []string{oidc.RS256, oidc.ES256},
	})
	return &Verifier{keys: keys, audience: audience, logger: logger}, nil
}

// audienceMatches compares audiences as canonical resource URIs (RFC 8707):
// equal after removing one trailing slash.
func audienceMatches(audience []string, resource string) bool {
	want := strings.TrimSuffix(resource, "/")
	for _, a := range audience {
		if strings.TrimSuffix(a, "/") == want {
			return true
		}
	}
	return false
}

type accessClaims struct {
	TenantID    string   `json:"tenant_id"`
	Permissions []string `json:"permissions"`
	Roles       []string `json:"roles"`
	Scope       string   `json:"scope"`
	ClientID    string   `json:"client_id"`
}

// Verify returns the principal for raw. Every failure wraps ErrInvalidToken
// with a generic message; details are logged, never returned.
func (v *Verifier) Verify(ctx context.Context, raw string) (Principal, error) {
	tok, err := v.keys.Verify(ctx, raw)
	if err != nil {
		v.logger.InfoContext(ctx, "token rejected", "reason", err)
		return Principal{}, ErrInvalidToken
	}
	if !audienceMatches(tok.Audience, v.audience) {
		return Principal{}, ErrInvalidToken
	}
	var c accessClaims
	if err := tok.Claims(&c); err != nil {
		return Principal{}, ErrInvalidToken
	}
	actor, err1 := uuid.Parse(tok.Subject)
	tenant, err2 := uuid.Parse(c.TenantID)
	if err1 != nil || err2 != nil {
		return Principal{}, ErrInvalidToken
	}
	perms := make(map[string]struct{}, len(c.Permissions))
	for _, p := range c.Permissions {
		perms[p] = struct{}{}
	}
	return Principal{
		ActorID:     actor,
		TenantID:    tenant,
		Kind:        KindUser,
		ClientID:    c.ClientID,
		Roles:       c.Roles,
		Permissions: perms,
		Scopes:      strings.Fields(c.Scope),
	}, nil
}
