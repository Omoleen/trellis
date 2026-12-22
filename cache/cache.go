// Package cache is a read-through cache with tenant-scoped keys (§9.1). The
// database is the truth: a cache failure falls back to reading it.
package cache

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/singleflight"

	"github.com/omoleen/trellis/database"
)

// Store is implemented by each CACHE_BACKEND driver.
type Store interface {
	Get(ctx context.Context, key string) (value []byte, found bool, err error)
	// Set stores value for ttl, which must be positive.
	Set(ctx context.Context, key string, value []byte, ttl time.Duration) error
	// Delete removes key on every replica.
	Delete(ctx context.Context, key string) error
}

var ErrNoTTL = errors.New("cache: Set needs a positive TTL")

// Key builds a cache key. It always starts with the tenant, so one tenant's
// entry is never served to another. Parts are escaped so they cannot run
// into each other.
func Key(tenantID uuid.UUID, domain string, parts ...string) string {
	var b strings.Builder
	b.WriteString("c:")
	b.WriteString(tenantID.String())
	for _, p := range append([]string{domain}, parts...) {
		b.WriteByte(':')
		b.WriteString(strings.NewReplacer(`\`, `\\`, ":", `\:`).Replace(p))
	}
	return b.String()
}

// Loader is one process's read-through cache. Concurrent loads of one key
// share a single call to the database.
type Loader struct {
	store Store
	group singleflight.Group
}

func NewLoader(s Store) *Loader { return &Loader{store: s} }

var ErrInTx = errors.New("cache: GetOrLoad inside a transaction would cache uncommitted data")

// GetOrLoad returns the cached value of key, or calls load, caches its result
// for ttl and returns it. It refuses to run inside a transaction. Cache errors
// fall back to load (fail open).
func GetOrLoad[T any](ctx context.Context, l *Loader, key string, ttl time.Duration, load func(context.Context) (T, error)) (T, error) {
	var zero T
	if database.InTx(ctx) {
		return zero, ErrInTx
	}
	if raw, found, err := l.store.Get(ctx, key); err == nil && found {
		var v T
		if json.Unmarshal(raw, &v) == nil {
			return v, nil
		}
	}
	v, err, _ := l.group.Do(key, func() (any, error) {
		// A caller that missed just before another flight stored the value
		// finds it here instead of loading again (C2).
		if raw, found, err := l.store.Get(ctx, key); err == nil && found {
			var v T
			if json.Unmarshal(raw, &v) == nil {
				return v, nil
			}
		}
		v, err := load(ctx)
		if err != nil {
			return nil, err
		}
		if raw, err := json.Marshal(v); err == nil {
			_ = l.store.Set(ctx, key, raw, ttl) // fail open: the value is still returned
		}
		return v, nil
	})
	if err != nil {
		return zero, err
	}
	return v.(T), nil
}

// RaceDelay is how long after a commit the second delete runs. A reader that
// loaded the old row just before the commit and set it just after is removed
// by the second delete.
var RaceDelay = 500 * time.Millisecond

// Invalidate deletes key after the current transaction commits (at once
// outside one), then once more after RaceDelay.
func Invalidate(ctx context.Context, s Store, key string) error {
	del := func(ctx context.Context) {
		_ = s.Delete(ctx, key) // TTLs bound staleness if a delete fails
		time.AfterFunc(RaceDelay, func() { _ = s.Delete(context.WithoutCancel(ctx), key) })
	}
	if database.InTx(ctx) {
		return database.AfterCommit(ctx, del)
	}
	del(ctx)
	return nil
}

// None is the CACHE_BACKEND=none driver: every read misses.
type None struct{}

func (None) Get(context.Context, string) ([]byte, bool, error) { return nil, false, nil }
func (None) Set(_ context.Context, _ string, _ []byte, ttl time.Duration) error {
	if ttl <= 0 {
		return ErrNoTTL
	}
	return nil
}
func (None) Delete(context.Context, string) error { return nil }
