package testkit

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/google/uuid"
)

// Issuer is an in-process OIDC issuer. Tests point auth.NewVerifier at URL()
// and mint real signed tokens, so authentication runs exactly as in production.
type Issuer struct {
	srv    *httptest.Server
	signer jose.Signer
}

func NewIssuer(t testing.TB) *Issuer {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jose.NewSigner(
		jose.SigningKey{Algorithm: jose.RS256, Key: jose.JSONWebKey{Key: key, KeyID: "test", Algorithm: "RS256"}},
		(&jose.SignerOptions{}).WithType("JWT"))
	if err != nil {
		t.Fatal(err)
	}
	iss := &Issuer{signer: signer}
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{
			"issuer":                                iss.srv.URL,
			"jwks_uri":                              iss.srv.URL + "/jwks",
			"authorization_endpoint":                iss.srv.URL + "/authorize",
			"token_endpoint":                        iss.srv.URL + "/token",
			"id_token_signing_alg_values_supported": []string{"RS256"},
		})
	})
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, jose.JSONWebKeySet{Keys: []jose.JSONWebKey{
			{Key: &key.PublicKey, KeyID: "test", Algorithm: "RS256", Use: "sig"},
		}})
	})
	iss.srv = httptest.NewServer(mux)
	t.Cleanup(iss.srv.Close)
	return iss
}

func (i *Issuer) URL() string { return i.srv.URL }

type TokenClaims struct {
	Subject     uuid.UUID
	Tenant      uuid.UUID // uuid.Nil: no tenant_id claim (an app without tenants)
	Audience    string
	Permissions []string
	Scopes      []string
	ClientID    string
	TTL         time.Duration  // default 5 minutes; negative for an expired token
	Extra       map[string]any // set or override any claim, for malformed-token tests
}

// Token returns a signed access token with the given claims.
func (i *Issuer) Token(t testing.TB, c TokenClaims) string {
	t.Helper()
	if c.TTL == 0 {
		c.TTL = 5 * time.Minute
	}
	now := time.Now()
	claims := map[string]any{
		"iss":         i.srv.URL,
		"sub":         c.Subject.String(),
		"aud":         []string{c.Audience},
		"iat":         now.Unix(),
		"exp":         now.Add(c.TTL).Unix(),
		"permissions": c.Permissions,
		"scope":       strings.Join(c.Scopes, " "),
		"client_id":   c.ClientID,
	}
	if c.Tenant != uuid.Nil {
		claims["tenant_id"] = c.Tenant.String()
	}
	for k, v := range c.Extra {
		claims[k] = v
	}
	raw, err := jwt.Signed(i.signer).Claims(claims).Serialize()
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v) // test server: an encode error only fails the calling test's request
}
