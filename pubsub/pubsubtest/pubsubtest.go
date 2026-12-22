// Package pubsubtest is the conformance suite every pub/sub driver passes (B2).
package pubsubtest

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/pubsub"
)

// Env is one replica's broker, plus a transaction manager for the
// publish-in-transaction cases (nil skips them).
type Env struct {
	Broker pubsub.Broker
	Tx     *database.TxManager
}

// Factory returns a fresh Env; brokers it returns for the same t share one
// backend, like replicas of one deployment.
type Factory func(t *testing.T) Env

func receive(t *testing.T, ch <-chan pubsub.Message, within time.Duration) (pubsub.Message, bool) {
	t.Helper()
	select {
	case m, ok := <-ch:
		return m, ok
	case <-time.After(within):
		return pubsub.Message{}, false
	}
}

func Run(t *testing.T, f Factory) {
	t.Run("a subscriber on another replica receives the message", func(t *testing.T) {
		t.Parallel()
		pub, sub := f(t), f(t)
		topic := pubsub.Topic(uuid.New(), "billing.invoices")
		ch, done := sub.Broker.Subscribe(topic)
		defer done()
		if err := pub.Broker.Publish(context.Background(), topic, []byte(`{"id":"inv_1"}`)); err != nil {
			t.Fatal(err)
		}
		m, ok := receive(t, ch, 5*time.Second)
		if !ok || m.Topic != topic || string(m.Payload) != `{"id":"inv_1"}` {
			t.Fatalf("got %+v (%v)", m, ok)
		}
	})

	t.Run("topics are separate, and one tenant never sees another's", func(t *testing.T) {
		t.Parallel()
		env := f(t)
		a, b := uuid.New(), uuid.New()
		chB, done := env.Broker.Subscribe(pubsub.Topic(b, "billing.invoices"))
		defer done()
		chOther, doneOther := env.Broker.Subscribe(pubsub.Topic(a, "orders"))
		defer doneOther()
		if err := env.Broker.Publish(context.Background(), pubsub.Topic(a, "billing.invoices"), []byte("x")); err != nil {
			t.Fatal(err)
		}
		// A message to a third topic marks the end: once it arrives, an
		// earlier misdelivered message would have arrived too.
		end, doneEnd := env.Broker.Subscribe("platform.end")
		defer doneEnd()
		if err := env.Broker.Publish(context.Background(), "platform.end", []byte("end")); err != nil {
			t.Fatal(err)
		}
		if _, ok := receive(t, end, 5*time.Second); !ok {
			t.Fatal("end marker not received")
		}
		select {
		case m := <-chB:
			t.Fatalf("tenant b received tenant a's message %+v", m)
		case m := <-chOther:
			t.Fatalf("another topic received %+v", m)
		default:
		}
	})

	t.Run("every subscriber gets a copy, and unsubscribing stops delivery", func(t *testing.T) {
		t.Parallel()
		env := f(t)
		topic := "platform.cache.invalidate"
		one, doneOne := env.Broker.Subscribe(topic)
		two, doneTwo := env.Broker.Subscribe(topic)
		defer doneTwo()
		if err := env.Broker.Publish(context.Background(), topic, []byte("k1")); err != nil {
			t.Fatal(err)
		}
		for _, ch := range []<-chan pubsub.Message{one, two} {
			if m, ok := receive(t, ch, 5*time.Second); !ok || string(m.Payload) != "k1" {
				t.Fatalf("a subscriber missed the message: %+v", m)
			}
		}
		doneOne()
		doneOne() // idempotent
		if _, ok := <-one; ok {
			t.Fatal("an ended subscription's channel is still open")
		}
		if err := env.Broker.Publish(context.Background(), topic, []byte("k2")); err != nil {
			t.Fatal(err)
		}
		if m, ok := receive(t, two, 5*time.Second); !ok || string(m.Payload) != "k2" {
			t.Fatalf("the remaining subscriber missed k2: %+v", m)
		}
	})

	t.Run("a slow subscriber does not hold up the others", func(t *testing.T) {
		t.Parallel()
		env := f(t)
		topic := "platform.slow"
		_, doneSlow := env.Broker.Subscribe(topic) // never read
		defer doneSlow()
		fast, doneFast := env.Broker.Subscribe(topic)
		defer doneFast()
		for i := range 200 { // more than any buffer
			if err := env.Broker.Publish(context.Background(), topic, []byte{byte(i)}); err != nil {
				t.Fatal(err)
			}
			if _, ok := receive(t, fast, 5*time.Second); !ok {
				t.Fatalf("message %d: the fast subscriber was held up", i)
			}
		}
	})

	t.Run("payloads are capped for every driver", func(t *testing.T) {
		t.Parallel()
		env := f(t)
		if err := env.Broker.Publish(context.Background(), "platform.big", make([]byte, pubsub.MaxPayload+1)); !errors.Is(err, pubsub.ErrTooLarge) {
			t.Fatalf("got %v, want ErrTooLarge", err)
		}
		ch, done := env.Broker.Subscribe("platform.max")
		defer done()
		max := bytes.Repeat([]byte{0xff}, pubsub.MaxPayload)
		if err := env.Broker.Publish(context.Background(), "platform.max", max); err != nil {
			t.Fatalf("a payload of exactly MaxPayload: %v", err)
		}
		if m, ok := receive(t, ch, 5*time.Second); !ok || !bytes.Equal(m.Payload, max) {
			t.Fatal("the largest allowed payload did not arrive intact")
		}
	})

	t.Run("inside a transaction, delivery waits for commit and never follows a rollback", func(t *testing.T) {
		t.Parallel()
		env := f(t)
		if env.Tx == nil {
			t.Skip("driver has no transactional publish")
		}
		ch, done := env.Broker.Subscribe("platform.tx")
		defer done()
		tenant := database.Tenant(uuid.New())
		errRollback := errors.New("roll back")
		_ = env.Tx.WithinTx(context.Background(), tenant, func(ctx context.Context) error {
			if err := env.Broker.Publish(ctx, "platform.tx", []byte("rolled back")); err != nil {
				t.Fatal(err)
			}
			return errRollback
		})
		err := env.Tx.WithinTx(context.Background(), tenant, func(ctx context.Context) error {
			if err := env.Broker.Publish(ctx, "platform.tx", []byte("committed")); err != nil {
				return err
			}
			if _, ok := receive(t, ch, 300*time.Millisecond); ok {
				t.Error("delivered before commit")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		m, ok := receive(t, ch, 5*time.Second)
		if !ok || string(m.Payload) != "committed" {
			t.Fatalf("got %q (%v), want only the committed message", m.Payload, ok)
		}
	})
}
