package auth

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/google/uuid"

	"github.com/omoleen/trellis/timeutil"
)

var ErrInvalidToken = errors.New("invalid token")

type Verifier struct {
	keys     *oidc.IDTokenVerifier
	audience string
	logger   *slog.Logger
	now      func() time.Time

	// Verified tokens, by their SHA-256: a client reuses a token for its
	// whole life, and checking its signature again is most of a read's
	// CPU. An entry lasts until the token expires, at most cacheTTL: the
	// signing keys are cached too (go-oidc refreshes them only on an
	// unknown key ID), so the cap adds no real delay to a key's removal.
	mu    sync.Mutex
	cache map[[sha256.Size]byte]cached
}

type cached struct {
	p     Principal
	until time.Time
}

const (
	cacheTTL  = 5 * time.Minute
	cacheSize = 10000 // entries; about 1 MB
)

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
	return &Verifier{keys: keys, audience: audience, logger: logger, now: timeutil.System{}.Now, cache: map[[sha256.Size]byte]cached{}}, nil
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
	key := sha256.Sum256([]byte(raw))
	now := v.now()
	v.mu.Lock()
	c, ok := v.cache[key]
	v.mu.Unlock()
	if ok && now.Before(c.until) {
		return c.p, nil
	}
	p, expiry, err := v.verify(ctx, raw)
	if err != nil {
		return Principal{}, err
	}
	until := now.Add(cacheTTL)
	if expiry.Before(until) {
		until = expiry
	}
	v.remember(key, p, until, now)
	return p, nil
}

// remember caches p until until. A full cache drops its expired entries,
// and everything if none had expired: a bound, not an LRU.
func (v *Verifier) remember(key [sha256.Size]byte, p Principal, until, now time.Time) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if len(v.cache) >= cacheSize {
		for k, c := range v.cache {
			if !now.Before(c.until) {
				delete(v.cache, k)
			}
		}
		if len(v.cache) >= cacheSize {
			clear(v.cache)
		}
	}
	v.cache[key] = cached{p: p, until: until}
}

func (v *Verifier) verify(ctx context.Context, raw string) (Principal, time.Time, error) {
	tok, err := v.keys.Verify(ctx, raw)
	if err != nil {
		v.logger.InfoContext(ctx, "token rejected", "reason", err)
		return Principal{}, time.Time{}, ErrInvalidToken
	}
	if !audienceMatches(tok.Audience, v.audience) {
		return Principal{}, time.Time{}, ErrInvalidToken
	}
	var c accessClaims
	if err := tok.Claims(&c); err != nil {
		return Principal{}, time.Time{}, ErrInvalidToken
	}
	actor, err1 := uuid.Parse(tok.Subject)
	tenant, err2 := uuid.Parse(c.TenantID)
	if err1 != nil || err2 != nil {
		return Principal{}, time.Time{}, ErrInvalidToken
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
	}, tok.Expiry, nil
}
