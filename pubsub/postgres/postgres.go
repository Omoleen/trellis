// Package postgres is the default pub/sub driver: LISTEN/NOTIFY on one
// channel, one dedicated listening connection per replica, fanned out in
// process by topic.
package postgres

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/pubsub"
)

const channel = "trellis_pubsub"

type envelope struct {
	Topic   string `json:"t"`
	Payload []byte `json:"p"`
}

var _ pubsub.Broker = (*Broker)(nil)

type Broker struct {
	pool   *pgxpool.Pool
	hub    *pubsub.Hub
	logger *slog.Logger
	cancel context.CancelFunc
	done   chan struct{}
	ready  chan struct{}
	once   sync.Once
}

// New starts the replica's listener. Ready() is closed once it listens. The
// listener keeps ctx's values (trace, logger fields) but runs until Close,
// not until ctx ends.
func New(ctx context.Context, pool *pgxpool.Pool, logger *slog.Logger) *Broker {
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	b := &Broker{pool: pool, hub: pubsub.NewHub(64), logger: logger, cancel: cancel,
		done: make(chan struct{}), ready: make(chan struct{})}
	go b.listen(ctx)
	return b
}

// Ready is closed once the listening connection is up for the first time.
func (b *Broker) Ready() <-chan struct{} { return b.ready }

// Publish sends with pg_notify: inside a transaction, Postgres delivers it on
// commit and drops it on rollback; outside one it is sent at once.
func (b *Broker) Publish(ctx context.Context, topic string, payload []byte) error {
	if len(payload) > pubsub.MaxPayload {
		return pubsub.ErrTooLarge
	}
	body, err := json.Marshal(envelope{Topic: topic, Payload: payload})
	if err != nil {
		return err
	}
	if tx, ok := database.TxFromContext(ctx); ok {
		_, err = tx.Exec(ctx, `SELECT pg_notify($1, $2)`, channel, string(body))
		return err
	}
	_, err = b.pool.Exec(ctx, `SELECT pg_notify($1, $2)`, channel, string(body))
	return err
}

func (b *Broker) Subscribe(topic string) (<-chan pubsub.Message, func()) {
	return b.hub.Subscribe(topic)
}

func (b *Broker) Close() error {
	b.cancel()
	<-b.done
	b.hub.Close()
	return nil
}

// listen holds the LISTEN connection, reconnecting with backoff. Messages
// sent while it is reconnecting are lost: they are hints (S3).
func (b *Broker) listen(ctx context.Context) {
	defer close(b.done)
	backoff := 100 * time.Millisecond
	for ctx.Err() == nil {
		err := b.session(ctx)
		if ctx.Err() != nil {
			return
		}
		b.logger.WarnContext(ctx, "pubsub: listener lost; reconnecting", "err", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

func (b *Broker) session(ctx context.Context) error {
	conn, err := pgx.ConnectConfig(ctx, b.pool.Config().ConnConfig.Copy())
	if err != nil {
		return err
	}
	// Closing ends the LISTEN; an error closing a connection we are done with changes nothing.
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	if _, err := conn.Exec(ctx, "LISTEN "+channel); err != nil {
		return err
	}
	b.once.Do(func() { close(b.ready) })
	for {
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			return err
		}
		var e envelope
		if err := json.Unmarshal([]byte(n.Payload), &e); err != nil {
			b.logger.WarnContext(ctx, "pubsub: undecodable notification", "err", err)
			continue
		}
		if dropped := b.hub.Deliver(pubsub.Message{Topic: e.Topic, Payload: e.Payload}); dropped > 0 {
			b.logger.WarnContext(ctx, "pubsub: slow subscribers missed a message", "topic", e.Topic, "dropped", dropped)
		}
	}
}
