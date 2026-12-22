// Package pubsub carries short live notifications between replicas (S4):
// cache invalidations, "something changed" hints for SSE streams. Messages
// are hints, not data: they carry IDs, the database is the truth, and a
// subscriber that falls behind loses messages rather than slowing anyone.
package pubsub

import (
	"context"
	"errors"
	"sync"

	"github.com/google/uuid"
)

// MaxPayload is the largest payload any driver accepts. Postgres NOTIFY
// carries at most 8000 bytes, and the postgres driver sends the payload
// base64-encoded with its topic; every driver uses the same limit, so code
// that works on one backend works on all.
const MaxPayload = 5000

// ErrTooLarge is returned for a payload over MaxPayload.
var ErrTooLarge = errors.New("pubsub: payload over 5000 bytes; send IDs, not data")

type Message struct {
	Topic   string
	Payload []byte
}

// Broker is implemented by each PUBSUB_BACKEND driver.
type Broker interface {
	// Publish sends payload to topic's subscribers on every replica. Inside a
	// transaction it is sent when the transaction commits, and never if it
	// rolls back.
	Publish(ctx context.Context, topic string, payload []byte) error
	// Subscribe returns a channel of topic's messages and a function that
	// ends the subscription.
	Subscribe(topic string) (<-chan Message, func())
	Close() error
}

// Topic builds a tenant-scoped topic name, so one tenant's subscribers never
// see another's notifications.
func Topic(tenantID uuid.UUID, name string) string {
	return "t:" + tenantID.String() + ":" + name
}

// Hub fans messages out to in-process subscribers. Drivers use it: each
// replica holds one connection to the backend and a Hub.
type Hub struct {
	mu     sync.Mutex
	subs   map[string]map[chan Message]struct{}
	buffer int
}

func NewHub(buffer int) *Hub {
	return &Hub{subs: map[string]map[chan Message]struct{}{}, buffer: buffer}
}

func (h *Hub) Subscribe(topic string) (<-chan Message, func()) {
	ch := make(chan Message, h.buffer)
	h.mu.Lock()
	if h.subs[topic] == nil {
		h.subs[topic] = map[chan Message]struct{}{}
	}
	h.subs[topic][ch] = struct{}{}
	h.mu.Unlock()
	var once sync.Once
	return ch, func() {
		once.Do(func() {
			h.mu.Lock()
			delete(h.subs[topic], ch)
			if len(h.subs[topic]) == 0 {
				delete(h.subs, topic)
			}
			h.mu.Unlock()
			close(ch)
		})
	}
}

// Deliver hands m to every subscriber of its topic. A subscriber whose
// buffer is full misses it. It reports how many subscribers were skipped.
func (h *Hub) Deliver(m Message) (dropped int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.subs[m.Topic] {
		select {
		case ch <- m:
		default:
			dropped++
		}
	}
	return dropped
}

// Close ends every subscription.
func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for topic, set := range h.subs {
		for ch := range set {
			close(ch)
		}
		delete(h.subs, topic)
	}
}
