// Package memory is the in-process pub/sub driver: tests and single-process
// local runs only (B3, R5).
package memory

import (
	"context"

	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/pubsub"
)

var _ pubsub.Broker = (*Broker)(nil)

type Broker struct{ hub *pubsub.Hub }

func New() *Broker { return &Broker{hub: pubsub.NewHub(64)} }

func (b *Broker) Publish(ctx context.Context, topic string, payload []byte) error {
	if len(payload) > pubsub.MaxPayload {
		return pubsub.ErrTooLarge
	}
	m := pubsub.Message{Topic: topic, Payload: append([]byte(nil), payload...)}
	if database.InTx(ctx) {
		return database.AfterCommit(ctx, func(context.Context) { b.hub.Deliver(m) })
	}
	b.hub.Deliver(m)
	return nil
}

func (b *Broker) Subscribe(topic string) (<-chan pubsub.Message, func()) {
	return b.hub.Subscribe(topic)
}

func (b *Broker) Close() error { b.hub.Close(); return nil }
