// Package memory is the per-replica cache driver: a bounded LRU with TTLs.
// Deletes are broadcast on pub/sub, so every replica drops the key (§10.8).
package memory

import (
	"container/list"
	"context"
	"sync"
	"time"

	"github.com/omoleen/trellis/cache"
	"github.com/omoleen/trellis/pubsub"
	"github.com/omoleen/trellis/timeutil"
)

// Topic carries invalidated keys between replicas.
const Topic = "platform.cache.invalidate"

var _ cache.Store = (*Store)(nil)

type entry struct {
	key     string
	value   []byte
	expires time.Time
}

type Store struct {
	mu       sync.Mutex
	capacity int
	order    *list.List // front: most recently used
	items    map[string]*list.Element
	clock    timeutil.Clock
	broker   pubsub.Broker
	stop     func()
	done     chan struct{}
}

// New creates the store and subscribes to other replicas' deletes.
func New(capacity int, broker pubsub.Broker, clock timeutil.Clock) *Store {
	if capacity <= 0 {
		panic("cache/memory: capacity must be positive")
	}
	ch, stop := broker.Subscribe(Topic)
	s := &Store{capacity: capacity, order: list.New(), items: map[string]*list.Element{},
		clock: clock, broker: broker, stop: stop, done: make(chan struct{})}
	go func() {
		defer close(s.done)
		for m := range ch {
			s.drop(string(m.Payload))
		}
	}()
	return s
}

func (s *Store) Get(_ context.Context, key string) ([]byte, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	el, ok := s.items[key]
	if !ok {
		return nil, false, nil
	}
	e := el.Value.(*entry)
	if !s.clock.Now().Before(e.expires) {
		s.order.Remove(el)
		delete(s.items, key)
		return nil, false, nil
	}
	s.order.MoveToFront(el)
	return e.value, true, nil
}

func (s *Store) Set(_ context.Context, key string, value []byte, ttl time.Duration) error {
	if ttl <= 0 {
		return cache.ErrNoTTL
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e := &entry{key: key, value: append([]byte(nil), value...), expires: s.clock.Now().Add(ttl)}
	if el, ok := s.items[key]; ok {
		el.Value = e
		s.order.MoveToFront(el)
		return nil
	}
	s.items[key] = s.order.PushFront(e)
	for s.order.Len() > s.capacity {
		oldest := s.order.Back()
		s.order.Remove(oldest)
		delete(s.items, oldest.Value.(*entry).key)
	}
	return nil
}

// Delete drops key here and tells every other replica to drop it.
func (s *Store) Delete(ctx context.Context, key string) error {
	s.drop(key)
	return s.broker.Publish(context.WithoutCancel(ctx), Topic, []byte(key))
}

func (s *Store) drop(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if el, ok := s.items[key]; ok {
		s.order.Remove(el)
		delete(s.items, key)
	}
}

// Close stops listening for other replicas' deletes.
func (s *Store) Close() error {
	s.stop()
	<-s.done
	return nil
}
