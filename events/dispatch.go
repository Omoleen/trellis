package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/jobs"
)

// Dispatcher turns the event log into one delivery job per subscriber. Each
// subscriber has a cursor row; a batch reads the events after its cursor,
// enqueues their deliveries and advances the cursor in one transaction, so a
// crash never loses or doubles a delivery. Replicas share the work: a cursor
// row is claimed with FOR UPDATE SKIP LOCKED.
type Dispatcher struct {
	bus      *Bus
	platform *database.TxManager // platform_rw
	batch    int
}

func NewDispatcher(b *Bus, platform *database.TxManager, batch int) *Dispatcher {
	return &Dispatcher{bus: b, platform: platform, batch: batch}
}

// EnsureCursors creates a cursor for every subscriber of a retained event
// type this binary knows (Bus.Retain), and refuses a subscriber that starts
// from "earliest" on a type that is not retained.
// "earliest" replays the retained log. "now" starts at the oldest transaction
// still running on the server: it never misses an event committed after the
// subscriber started, and may also receive a few committed just before (those
// newer than that oldest transaction). Subscribers are idempotent per
// event_id (J3), so that overlap is harmless.
func (d *Dispatcher) EnsureCursors(ctx context.Context) error {
	subs, err := d.bus.retainedSubscriptions()
	if err != nil {
		return err
	}
	return ensureCursors(ctx, d.platform, subs)
}

func ensureCursors(ctx context.Context, platform *database.TxManager, subs []Subscription) error {
	return platform.WithinTx(ctx, database.Platform(), func(ctx context.Context) error {
		return insertCursors(ctx, platform.Conn(ctx), subs)
	})
}

// insertCursors creates the missing cursors, in conn's open transaction.
func insertCursors(ctx context.Context, conn interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}, subs []Subscription) error {
	{
		for _, s := range subs {
			if _, err := conn.Exec(ctx, `
				INSERT INTO platform.event_cursors (subscriber, event_type, txid, position)
				SELECT $1, $2,
				       CASE WHEN $3 = 'earliest' THEN '0'::xid8 ELSE pg_snapshot_xmin(pg_current_snapshot()) END,
				       CASE WHEN $3 = 'earliest' THEN 0 ELSE COALESCE((SELECT max(position) FROM platform.events), 0) END
				ON CONFLICT (subscriber) DO NOTHING`, s.Name, s.EventType, s.From); err != nil {
				return fmt.Errorf("cursor %s: %w", s.Name, err)
			}
		}
		return nil
	}
}

// DispatchOnce moves up to batch events for each subscriber whose cursor is
// free. It reports how many deliveries it enqueued. It serves every
// subscription that has a cursor, retained or not: when a type stops being
// retained, the events older binaries wrote to the log still drain.
func (d *Dispatcher) DispatchOnce(ctx context.Context) (int, error) {
	total := 0
	for _, s := range d.bus.Subscriptions() {
		n, err := d.dispatch(ctx, s)
		if err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

func (d *Dispatcher) dispatch(ctx context.Context, s Subscription) (int, error) {
	n := 0
	err := d.platform.WithinTx(ctx, database.Platform(), func(ctx context.Context) error {
		conn := d.platform.Conn(ctx)
		var txid string
		var position int64
		err := conn.QueryRow(ctx, `
			SELECT txid::text, position FROM platform.event_cursors
			WHERE subscriber = $1 FOR UPDATE SKIP LOCKED`, s.Name).Scan(&txid, &position)
		if err != nil {
			return ignoreNoRows(err) // another replica holds this cursor
		}
		// Only events whose transactions are older than every running one:
		// identity positions are allocated before commit, so ordering by
		// position alone could skip a slow transaction's event.
		// ORDER BY names the table's columns: the output column txid_text is
		// text, and sorting by it would put "1000" before "999", so a full
		// batch would move the cursor past events it never delivered.
		rows, err := conn.Query(ctx, `
			SELECT e.txid::text AS txid_text, e.position, e.envelope FROM platform.events e
			WHERE e.event_type = $1
			  AND (e.txid, e.position) > ($2::xid8, $3)
			  AND e.txid < pg_snapshot_xmin(pg_current_snapshot())
			ORDER BY e.txid, e.position
			LIMIT $4`, s.EventType, txid, position, d.batch)
		if err != nil {
			return err
		}
		type row struct {
			txid     string
			position int64
			env      Envelope
		}
		var batch []row
		for rows.Next() {
			var r row
			var raw []byte
			if err := rows.Scan(&r.txid, &r.position, &raw); err != nil {
				rows.Close()
				return err
			}
			if err := json.Unmarshal(raw, &r.env); err != nil {
				rows.Close()
				return err
			}
			batch = append(batch, r)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, r := range batch {
			by := auth.System("dispatcher", r.env.TenantID, r.env.ActorID)
			if err := jobs.Enqueue(ctx, d.bus.queue, by, Delivery{Subscriber: s.Name, Event: r.env}, jobs.EnqueueOptions{
				DedupKey: s.Name + ":" + r.env.EventID.String(),
			}); err != nil {
				return err
			}
			txid, position = r.txid, r.position
			n++
		}
		if n == 0 {
			return nil
		}
		_, err = conn.Exec(ctx, `
			UPDATE platform.event_cursors SET txid = $2::xid8, position = $3, updated_at = now()
			WHERE subscriber = $1`, s.Name, txid, position)
		return err
	})
	return n, err
}

func ignoreNoRows(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	return err
}
