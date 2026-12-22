package memory_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/omoleen/trellis/cache"
	"github.com/omoleen/trellis/cache/memory"
	pubsubmem "github.com/omoleen/trellis/pubsub/memory"
	"github.com/omoleen/trellis/testkit"
	"github.com/omoleen/trellis/timeutil"
)

var ctx = context.Background()

func get(t *testing.T, s cache.Store, key string) (string, bool) {
	t.Helper()
	v, ok, err := s.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	return string(v), ok
}

func TestEntriesExpireAtTheirTTL(t *testing.T) {
	t.Parallel()
	clock := timeutil.NewManual(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	s := memory.New(10, pubsubmem.New(), clock)
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Set(ctx, "k", []byte("v"), time.Minute); err != nil {
		t.Fatal(err)
	}
	clock.Advance(59 * time.Second)
	if v, ok := get(t, s, "k"); !ok || v != "v" {
		t.Fatal("expired early")
	}
	clock.Advance(time.Second)
	if _, ok := get(t, s, "k"); ok {
		t.Fatal("served after its TTL")
	}
}

func TestEveryEntryNeedsATTL(t *testing.T) {
	t.Parallel()
	s := memory.New(10, pubsubmem.New(), timeutil.System{})
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Set(ctx, "k", []byte("v"), 0); !errors.Is(err, cache.ErrNoTTL) {
		t.Fatalf("got %v", err)
	}
}

func TestTheLeastRecentlyUsedEntryIsEvicted(t *testing.T) {
	t.Parallel()
	s := memory.New(2, pubsubmem.New(), timeutil.System{})
	t.Cleanup(func() { _ = s.Close() })
	_ = s.Set(ctx, "a", []byte("1"), time.Minute)
	_ = s.Set(ctx, "b", []byte("2"), time.Minute)
	get(t, s, "a") // a is now the most recently used
	_ = s.Set(ctx, "c", []byte("3"), time.Minute)
	if _, ok := get(t, s, "b"); ok {
		t.Fatal("b should have been evicted")
	}
	if _, ok := get(t, s, "a"); !ok {
		t.Fatal("a, recently used, was evicted")
	}
	_ = s.Set(ctx, "a", []byte("1b"), time.Minute) // overwrite keeps the count
	if v, _ := get(t, s, "a"); v != "1b" {
		t.Fatalf("overwrite: %q", v)
	}
	if _, ok := get(t, s, "c"); !ok {
		t.Fatal("overwriting a evicted c")
	}
}

func TestStoredValuesAreCopies(t *testing.T) {
	t.Parallel()
	s := memory.New(10, pubsubmem.New(), timeutil.System{})
	t.Cleanup(func() { _ = s.Close() })
	v := []byte("abc")
	_ = s.Set(ctx, "k", v, time.Minute)
	v[0] = 'X'
	if got, _ := get(t, s, "k"); got != "abc" {
		t.Fatalf("the caller's later write changed the cache: %q", got)
	}
}

func TestADeleteOnOneReplicaDropsTheKeyOnAll(t *testing.T) {
	t.Parallel()
	broker := pubsubmem.New() // one backend, shared by both replicas
	a := memory.New(10, broker, timeutil.System{})
	b := memory.New(10, broker, timeutil.System{})
	t.Cleanup(func() { _ = a.Close() })
	t.Cleanup(func() { _ = b.Close() })
	_ = a.Set(ctx, "k", []byte("v"), time.Minute)
	_ = b.Set(ctx, "k", []byte("v"), time.Minute)
	if err := a.Delete(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if _, ok := get(t, a, "k"); ok {
		t.Fatal("not dropped locally")
	}
	testkit.Eventually(t, 5*time.Second, func() (bool, error) { _, ok := get(t, b, "k"); return !ok, nil })
}
