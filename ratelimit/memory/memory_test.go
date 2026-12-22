package memory_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omoleen/trellis/ratelimit"
	"github.com/omoleen/trellis/ratelimit/memory"
	"github.com/omoleen/trellis/timeutil"
)

var (
	ctx   = context.Background()
	start = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rule  = ratelimit.Rule{Rate: 1, Burst: 3} // 1 call per second, bursts of 3
)

func one() int { return 1 }

func allow(t *testing.T, l *memory.Limiter, key string, cost int) ratelimit.Decision {
	t.Helper()
	d, err := l.Allow(ctx, key, rule, cost)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestABurstThenTheSustainedRate(t *testing.T) {
	t.Parallel()
	clock := timeutil.NewManual(start)
	l := memory.New(100, one, clock)
	for i := range 3 {
		if d := allow(t, l, "k", 1); !d.Allowed || d.Remaining != 2-i || d.Limit != 3 {
			t.Fatalf("call %d: %+v", i+1, d)
		}
	}
	d := allow(t, l, "k", 1)
	if d.Allowed || d.RetryAfter != time.Second || d.Reset != 3*time.Second {
		t.Fatalf("4th call: %+v, want denied, retry in 1s, full again in 3s", d)
	}
	clock.Advance(time.Second)
	if d := allow(t, l, "k", 1); !d.Allowed {
		t.Fatalf("after 1s: %+v", d)
	}
	if d := allow(t, l, "k", 1); d.Allowed {
		t.Fatal("a denied call must not have consumed a token")
	}
}

func TestBucketsAreSeparatePerKey(t *testing.T) {
	t.Parallel()
	l := memory.New(100, one, timeutil.NewManual(start))
	for range 3 {
		allow(t, l, "tenant-a", 1)
	}
	if d := allow(t, l, "tenant-b", 1); !d.Allowed {
		t.Fatal("one caller's spending limited another")
	}
}

func TestEachReplicaEnforcesItsShare(t *testing.T) {
	t.Parallel()
	var live atomic.Int64
	live.Store(3)
	clock := timeutil.NewManual(start)
	l := memory.New(100, func() int { return int(live.Load()) }, clock)
	big := ratelimit.Rule{Rate: 3, Burst: 9}
	allowed := 0
	for range 10 {
		if d, _ := l.Allow(ctx, "k", big, 1); d.Allowed {
			allowed++
		}
	}
	if allowed != 3 {
		t.Fatalf("with 3 replicas, one replica allowed %d of a burst of 9, want 3", allowed)
	}
	// Two replicas scale down: this one takes the whole limit. Its bucket
	// keeps the tokens it has and refills toward the larger burst at the
	// larger rate, so the share grows without a sudden extra burst.
	live.Store(1)
	if d, _ := l.Allow(ctx, "k", big, 1); d.Allowed || d.Limit != 9 {
		t.Fatalf("right after scaling down: %+v, want the new burst of 9 and no free tokens", d)
	}
	clock.Advance(3 * time.Second) // at the new rate of 3/s: a full bucket of 9
	allowed = 0
	for range 10 {
		if d, _ := l.Allow(ctx, "k", big, 1); d.Allowed {
			allowed++
		}
	}
	if allowed != 9 {
		t.Fatalf("with 1 replica after 3s: allowed %d, want the full burst of 9", allowed)
	}
}

func TestWeightedCalls(t *testing.T) {
	t.Parallel()
	l := memory.New(100, one, timeutil.NewManual(start))
	if d := allow(t, l, "k", 2); !d.Allowed || d.Remaining != 1 {
		t.Fatalf("a cost-2 call: %+v", d)
	}
	if d := allow(t, l, "k", 2); d.Allowed {
		t.Fatal("a cost-2 call allowed with one token left")
	}
	if d := allow(t, l, "other", 5); d.Allowed || d.RetryAfter != 5*time.Second {
		t.Fatalf("a call costing more than the burst: %+v", d)
	}
}

func TestOldBucketsAreDroppedAtCapacity(t *testing.T) {
	t.Parallel()
	l := memory.New(2, one, timeutil.NewManual(start))
	for range 3 {
		allow(t, l, "a", 1) // spend a
	}
	allow(t, l, "b", 1)
	allow(t, l, "c", 1) // a is the least recently used: dropped
	if d := allow(t, l, "a", 1); !d.Allowed || d.Remaining != 2 {
		t.Fatalf("a dropped bucket starts full again: %+v", d)
	}
}
