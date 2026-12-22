// Package memory is the in-process rate limiter. Each replica enforces its
// share of the global limit: the rule divided by the live api replicas,
// recomputed as replicas come and go (§10.8). Approximate, no dependency.
package memory

import (
	"container/list"
	"context"
	"math"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/omoleen/trellis/ratelimit"
	"github.com/omoleen/trellis/timeutil"
)

var _ ratelimit.Limiter = (*Limiter)(nil)

type bucket struct {
	key     string
	limiter *rate.Limiter
}

type Limiter struct {
	mu       sync.Mutex
	capacity int // buckets kept; the least recently used is dropped (it refills anyway)
	order    *list.List
	buckets  map[string]*list.Element
	live     func() int // live api replicas (instances.Registry.Live)
	clock    timeutil.Clock
}

func New(capacity int, live func() int, clock timeutil.Clock) *Limiter {
	if capacity <= 0 {
		panic("ratelimit/memory: capacity must be positive")
	}
	return &Limiter{capacity: capacity, order: list.New(), buckets: map[string]*list.Element{}, live: live, clock: clock}
}

func (l *Limiter) Allow(_ context.Context, key string, rule ratelimit.Rule, cost int) (ratelimit.Decision, error) {
	replicas := max(1, l.live())
	r := rate.Limit(rule.Rate / float64(replicas))
	burst := max(1, rule.Burst/replicas)
	now := l.clock.Now()

	l.mu.Lock()
	defer l.mu.Unlock()
	lim := l.bucket(key, r, burst)
	if lim.Limit() != r || lim.Burst() != burst { // the replica count changed
		lim.SetLimitAt(now, r)
		lim.SetBurstAt(now, burst)
	}
	d := ratelimit.Decision{Limit: burst}
	res := lim.ReserveN(now, cost)
	switch {
	case !res.OK(): // costs more than a full bucket: never allowed at this rate
		d.RetryAfter = time.Duration(float64(cost) / float64(r) * float64(time.Second))
	case res.DelayFrom(now) > 0:
		d.RetryAfter = res.DelayFrom(now)
		res.CancelAt(now)
	default:
		d.Allowed = true
	}
	tokens := lim.TokensAt(now)
	d.Remaining = max(0, int(math.Floor(tokens)))
	if r > 0 {
		d.Reset = time.Duration((float64(burst) - tokens) / float64(r) * float64(time.Second))
	}
	return d, nil
}

func (l *Limiter) bucket(key string, r rate.Limit, burst int) *rate.Limiter {
	if el, ok := l.buckets[key]; ok {
		l.order.MoveToFront(el)
		return el.Value.(*bucket).limiter
	}
	b := &bucket{key: key, limiter: rate.NewLimiter(r, burst)}
	b.limiter.SetLimitAt(l.clock.Now(), r) // start full at the clock's time
	l.buckets[key] = l.order.PushFront(b)
	for l.order.Len() > l.capacity {
		oldest := l.order.Back()
		l.order.Remove(oldest)
		delete(l.buckets, oldest.Value.(*bucket).key)
	}
	return b.limiter
}
