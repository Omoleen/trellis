package cache_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/cache"
	"github.com/omoleen/trellis/cache/memory"
	pubsubmem "github.com/omoleen/trellis/pubsub/memory"
	"github.com/omoleen/trellis/testkit"
	"github.com/omoleen/trellis/timeutil"
)

func newStore(t *testing.T) *memory.Store {
	t.Helper()
	broker := pubsubmem.New()
	s := memory.New(100, broker, timeutil.System{})
	t.Cleanup(func() { _ = s.Close(); _ = broker.Close() })
	return s
}

func TestKeysAreTenantScopedAndPartsCannotCollide(t *testing.T) {
	t.Parallel()
	a, b := uuid.New(), uuid.New()
	if cache.Key(a, "billing", "invoice", "1") == cache.Key(b, "billing", "invoice", "1") {
		t.Fatal("two tenants share a key")
	}
	if cache.Key(a, "billing", "a:b", "c") == cache.Key(a, "billing", "a", "b:c") {
		t.Fatal("parts containing the separator collided")
	}
}

type invoice struct {
	ID    string `json:"id"`
	Total int    `json:"total"`
}

func TestGetOrLoadLoadsOnceThenServesTheCache(t *testing.T) {
	t.Parallel()
	l := cache.NewLoader(newStore(t))
	var loads atomic.Int32
	load := func(context.Context) (invoice, error) { loads.Add(1); return invoice{ID: "inv_1", Total: 42}, nil }
	for range 3 {
		got, err := cache.GetOrLoad(context.Background(), l, "k", time.Minute, load)
		if err != nil || got.Total != 42 {
			t.Fatalf("got %+v, %v", got, err)
		}
	}
	if loads.Load() != 1 {
		t.Fatalf("loaded %d times, want once", loads.Load())
	}
}

func TestConcurrentMissesShareOneLoad(t *testing.T) {
	t.Parallel()
	l := cache.NewLoader(newStore(t))
	var loads atomic.Int32
	release := make(chan struct{})
	load := func(context.Context) (int, error) { loads.Add(1); <-release; return 7, nil }
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() { _, _ = cache.GetOrLoad(context.Background(), l, "hot", time.Minute, load) })
	}
	testkit.Eventually(t, 5*time.Second, func() (bool, error) { return loads.Load() >= 1, nil })
	close(release)
	wg.Wait()
	if loads.Load() != 1 {
		t.Fatalf("a stampede ran %d loads, want 1 (C2)", loads.Load())
	}
}

func TestLoadErrorsAreNotCached(t *testing.T) {
	t.Parallel()
	l := cache.NewLoader(newStore(t))
	boom := errors.New("db down")
	if _, err := cache.GetOrLoad(context.Background(), l, "k", time.Minute, func(context.Context) (int, error) { return 0, boom }); !errors.Is(err, boom) {
		t.Fatalf("got %v", err)
	}
	if got, err := cache.GetOrLoad(context.Background(), l, "k", time.Minute, func(context.Context) (int, error) { return 5, nil }); err != nil || got != 5 {
		t.Fatalf("after an error the next call must load again: %d, %v", got, err)
	}
}

type broken struct{}

func (broken) Get(context.Context, string) ([]byte, bool, error) {
	return nil, false, errors.New("redis down")
}
func (broken) Set(context.Context, string, []byte, time.Duration) error {
	return errors.New("redis down")
}
func (broken) Delete(context.Context, string) error { return errors.New("redis down") }

func TestABrokenCacheFailsOpen(t *testing.T) {
	t.Parallel()
	got, err := cache.GetOrLoad(context.Background(), cache.NewLoader(broken{}), "k", time.Minute,
		func(context.Context) (int, error) { return 9, nil })
	if err != nil || got != 9 {
		t.Fatalf("got %d, %v; want the database value", got, err)
	}
}

func TestNoneAlwaysMissesButStillRequiresATTL(t *testing.T) {
	t.Parallel()
	var loads atomic.Int32
	l := cache.NewLoader(cache.None{})
	for range 2 {
		_, _ = cache.GetOrLoad(context.Background(), l, "k", time.Minute, func(context.Context) (int, error) { loads.Add(1); return 1, nil })
	}
	if loads.Load() != 2 {
		t.Fatalf("none cached something: %d loads", loads.Load())
	}
	if err := (cache.None{}).Set(context.Background(), "k", nil, 0); !errors.Is(err, cache.ErrNoTTL) {
		t.Fatalf("got %v", err)
	}
}

// staleOnce misses the first Get after the first Set, whatever the store
// holds: the lookup a caller made just before another caller's load stored
// the value, arriving late.
type staleOnce struct {
	*memory.Store
	set, missed atomic.Bool
}

func (s *staleOnce) Set(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	defer s.set.Store(true)
	return s.Store.Set(ctx, key, value, ttl)
}

func (s *staleOnce) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if s.set.Load() && s.missed.CompareAndSwap(false, true) {
		return nil, false, nil
	}
	return s.Store.Get(ctx, key)
}

// The window the stampede test can only hit by chance, made certain: a
// caller whose lookup missed after the value was stored does not load again.
func TestAMissJustAfterALoadDoesNotLoadAgain(t *testing.T) {
	t.Parallel()
	l := cache.NewLoader(&staleOnce{Store: newStore(t)})
	var loads atomic.Int32
	load := func(context.Context) (int, error) { loads.Add(1); return 7, nil }
	for range 2 {
		if v, err := cache.GetOrLoad(context.Background(), l, "k", time.Minute, load); err != nil || v != 7 {
			t.Fatalf("got %d, %v", v, err)
		}
	}
	if loads.Load() != 1 {
		t.Fatalf("loaded %d times, want once", loads.Load())
	}
}
