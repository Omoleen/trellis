package auth_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/testkit"
)

const resource = "https://api.example.test"

func newVerifier(t *testing.T, iss *testkit.Issuer, audience string) *auth.Verifier {
	t.Helper()
	v, err := auth.NewVerifier(context.Background(), iss.URL(), audience, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestVerifyBuildsThePrincipalFromTheToken(t *testing.T) {
	t.Parallel()
	iss := testkit.NewIssuer(t)
	sub, tenant := uuid.New(), uuid.New()
	raw := iss.Token(t, testkit.TokenClaims{
		Subject: sub, Tenant: tenant, Audience: resource, ClientID: "web",
		Permissions: []string{"billing.invoices.read"}, Scopes: []string{"a", "b"},
		Extra: map[string]any{"roles": []string{"accountant"}},
	})
	p, err := newVerifier(t, iss, resource).Verify(context.Background(), raw)
	if err != nil {
		t.Fatal(err)
	}
	if p.ActorID != sub || p.TenantID != tenant || p.Kind != auth.KindUser || p.ClientID != "web" ||
		!p.HasPermission("billing.invoices.read") || !slices.Equal(p.Scopes, []string{"a", "b"}) ||
		!slices.Equal(p.Roles, []string{"accountant"}) {
		t.Fatalf("got %+v", p)
	}
}

func TestVerifyAcceptsAudienceWithOrWithoutTrailingSlash(t *testing.T) {
	t.Parallel()
	iss := testkit.NewIssuer(t)
	for _, aud := range []string{resource, resource + "/"} {
		raw := iss.Token(t, testkit.TokenClaims{Subject: uuid.New(), Tenant: uuid.New(), Audience: aud})
		for _, configured := range []string{resource, resource + "/"} {
			if _, err := newVerifier(t, iss, configured).Verify(context.Background(), raw); err != nil {
				t.Errorf("token aud %q, verifier %q: %v", aud, configured, err)
			}
		}
	}
}

func TestVerifyRejects(t *testing.T) {
	t.Parallel()
	iss := testkit.NewIssuer(t)
	other := testkit.NewIssuer(t)
	ok := testkit.TokenClaims{Subject: uuid.New(), Tenant: uuid.New(), Audience: resource}
	with := func(change func(*testkit.TokenClaims)) testkit.TokenClaims { c := ok; change(&c); return c }
	cases := []struct {
		name string
		raw  string
	}{
		{"garbage", "not-a-jwt"},
		{"expired", iss.Token(t, with(func(c *testkit.TokenClaims) { c.TTL = -time.Minute }))},
		{"another audience", iss.Token(t, with(func(c *testkit.TokenClaims) { c.Audience = "https://other.example.test" }))},
		{"audience that only shares a prefix", iss.Token(t, with(func(c *testkit.TokenClaims) { c.Audience = resource + "/admin" }))},
		{"another issuer", other.Token(t, ok)},
		{"subject is not a UUID", iss.Token(t, with(func(c *testkit.TokenClaims) { c.Extra = map[string]any{"sub": "alice"} }))},
		{"tenant is not a UUID", iss.Token(t, with(func(c *testkit.TokenClaims) { c.Extra = map[string]any{"tenant_id": "acme"} }))},
		{"claims of the wrong type", iss.Token(t, with(func(c *testkit.TokenClaims) { c.Extra = map[string]any{"permissions": "all"} }))},
	}
	v := newVerifier(t, iss, resource)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			if _, err := v.Verify(context.Background(), c.raw); !errors.Is(err, auth.ErrInvalidToken) {
				t.Fatalf("got %v, want ErrInvalidToken", err)
			}
		})
	}
}

func TestNewVerifierFailsWithoutDiscovery(t *testing.T) {
	t.Parallel()
	if _, err := auth.NewVerifier(context.Background(), "http://127.0.0.1:1", resource, slog.Default()); err == nil {
		t.Fatal("verifier built for an unreachable issuer")
	}
}

// A verified token is served from the cache until it expires, never after.
func TestACachedTokenStillExpires(t *testing.T) {
	t.Parallel()
	iss := testkit.NewIssuer(t)
	v := newVerifier(t, iss, resource)
	raw := iss.Token(t, testkit.TokenClaims{Subject: uuid.New(), Tenant: uuid.New(), Audience: resource, TTL: 2 * time.Second})
	for range 2 { // the second is served from the cache
		if _, err := v.Verify(context.Background(), raw); err != nil {
			t.Fatal(err)
		}
	}
	<-time.After(3 * time.Second)
	if _, err := v.Verify(context.Background(), raw); !errors.Is(err, auth.ErrInvalidToken) {
		t.Fatalf("got %v, want the expired token rejected", err)
	}
}
