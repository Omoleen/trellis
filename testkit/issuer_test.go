package testkit_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/google/uuid"

	"github.com/omoleen/trellis/testkit"
)

const audience = "https://api.example.test"

func verifier(t *testing.T, iss *testkit.Issuer, aud string) *oidc.IDTokenVerifier {
	t.Helper()
	provider, err := oidc.NewProvider(context.Background(), iss.URL())
	if err != nil {
		t.Fatal(err)
	}
	return provider.Verifier(&oidc.Config{ClientID: aud})
}

func TestIssuerTokensVerifyWithTheirClaims(t *testing.T) {
	t.Parallel()
	iss := testkit.NewIssuer(t)
	sub, tenant := uuid.New(), uuid.New()
	raw := iss.Token(t, testkit.TokenClaims{
		Subject: sub, Tenant: tenant, Audience: audience,
		Permissions: []string{"billing.invoices.read"}, Scopes: []string{"invoices:read", "invoices:write"}, ClientID: "cli",
	})
	tok, err := verifier(t, iss, audience).Verify(context.Background(), raw)
	if err != nil {
		t.Fatal(err)
	}
	var c struct {
		TenantID    string   `json:"tenant_id"`
		Permissions []string `json:"permissions"`
		Scope       string   `json:"scope"`
		ClientID    string   `json:"client_id"`
	}
	if err := tok.Claims(&c); err != nil {
		t.Fatal(err)
	}
	if tok.Subject != sub.String() || c.TenantID != tenant.String() || c.ClientID != "cli" ||
		!slices.Equal(c.Permissions, []string{"billing.invoices.read"}) || c.Scope != "invoices:read invoices:write" {
		t.Fatalf("claims did not round-trip: sub=%s %+v", tok.Subject, c)
	}
	if ttl := time.Until(tok.Expiry); ttl < 4*time.Minute || ttl > 5*time.Minute {
		t.Fatalf("default TTL = %s, want 5 minutes", ttl)
	}
}

func TestIssuerExpiredTokenIsRejected(t *testing.T) {
	t.Parallel()
	iss := testkit.NewIssuer(t)
	raw := iss.Token(t, testkit.TokenClaims{Subject: uuid.New(), Tenant: uuid.New(), Audience: audience, TTL: -time.Minute})
	if _, err := verifier(t, iss, audience).Verify(context.Background(), raw); err == nil {
		t.Fatal("expired token verified")
	}
}

func TestIssuerTokenForAnotherAudienceIsRejected(t *testing.T) {
	t.Parallel()
	iss := testkit.NewIssuer(t)
	raw := iss.Token(t, testkit.TokenClaims{Subject: uuid.New(), Tenant: uuid.New(), Audience: "https://other.example.test"})
	if _, err := verifier(t, iss, audience).Verify(context.Background(), raw); err == nil {
		t.Fatal("token for another audience verified")
	}
}

func TestTokenFromAnotherIssuerIsRejected(t *testing.T) {
	t.Parallel()
	ours, theirs := testkit.NewIssuer(t), testkit.NewIssuer(t)
	raw := theirs.Token(t, testkit.TokenClaims{Subject: uuid.New(), Tenant: uuid.New(), Audience: audience})
	if _, err := verifier(t, ours, audience).Verify(context.Background(), raw); err == nil {
		t.Fatal("token signed by another issuer verified")
	}
}
