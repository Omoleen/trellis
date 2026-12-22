//go:build integration

package housekeeping_test

import (
	"context"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/housekeeping"
	"github.com/omoleen/trellis/jobs"
)

type env struct {
	owner    *pgx.Conn
	platform *database.TxManager
}

func setup(t *testing.T) env {
	t.Helper()
	db := pg.DB(t)
	owner, err := pgx.Connect(context.Background(), db.OwnerURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Close(context.Background()) })
	pool, err := database.NewPool(context.Background(), db.AppURL, "housekeeping-test", 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return env{owner: owner, platform: database.NewTxManager(pool, nil, "platform_rw", false)}
}

func (e env) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := e.owner.Exec(context.Background(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

// event inserts an event of type typ, ageDays old, and returns its position.
func (e env) event(t *testing.T, typ string, ageDays int) int64 {
	t.Helper()
	var pos int64
	if err := e.owner.QueryRow(context.Background(), `
		INSERT INTO platform.events (event_id, event_type, tenant_id, envelope, created_at)
		VALUES (gen_random_uuid(), $1, gen_random_uuid(), '{}', now() - make_interval(days => $2))
		RETURNING position`, typ, ageDays).Scan(&pos); err != nil {
		t.Fatal(err)
	}
	return pos
}

// cursorAt places subscriber's cursor just after the event at pos.
func (e env) cursorAt(t *testing.T, subscriber, typ string, pos int64) {
	t.Helper()
	e.exec(t, `INSERT INTO platform.event_cursors (subscriber, event_type, txid, position)
		SELECT $1, $2, txid, position FROM platform.events WHERE position = $3`, subscriber, typ, pos)
}

func (e env) remaining(t *testing.T) []int64 {
	t.Helper()
	rows, err := e.owner.Query(context.Background(), `SELECT position FROM platform.events ORDER BY position`)
	if err != nil {
		t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestRetentionKeepsWhatAnySubscriberStillNeeds(t *testing.T) {
	t.Parallel()
	e := setup(t)
	oldA1 := e.event(t, "a", 40)
	oldA2 := e.event(t, "a", 40)
	oldB := e.event(t, "b", 40)
	recentA := e.event(t, "a", 1)
	e.event(t, "c", 40)                 // old, and no subscriber at all
	e.cursorAt(t, "fast", "a", recentA) // has everything of type a
	e.cursorAt(t, "slow", "a", oldA1)   // still needs oldA2 and recentA
	e.cursorAt(t, "b-sub", "b", oldB)   // has b

	got, err := housekeeping.Retain(context.Background(), e.platform, housekeeping.Options{})
	if err != nil {
		t.Fatal(err)
	}
	// oldA1: past retention and behind every a cursor; oldB: behind its only
	// cursor; the type-c event: no cursor. oldA2 is still owed to "slow"; recentA is recent.
	if want := []int64{oldA2, recentA}; !slices.Equal(e.remaining(t), want) || got.Events != 3 {
		t.Fatalf("left %v (deleted %d), want %v", e.remaining(t), got.Events, want)
	}
}

func TestRetentionOfIdempotencyAndInstances(t *testing.T) {
	t.Parallel()
	e := setup(t)
	e.exec(t, `INSERT INTO platform.idempotency (scope, key, request_hash, claim_token, status, locked_until, created_at) VALUES
		('s', 'old', '\x00', gen_random_uuid(), 'completed', now(), now() - interval '25 hours'),
		('s', 'new', '\x00', gen_random_uuid(), 'completed', now(), now() - interval '1 hour')`)
	e.exec(t, `INSERT INTO platform.instances (id, role, version, heartbeat_at) VALUES
		('gone', 'api', '1', now() - interval '2 hours'), ('here', 'api', '1', now())`)
	got, err := housekeeping.Retain(context.Background(), e.platform, housekeeping.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Idempotency != 1 || got.Instances != 1 {
		t.Fatalf("deleted %+v, want one idempotency row and one instance", got)
	}
	var keys, ids []string
	for _, q := range []struct {
		sql string
		out *[]string
	}{{`SELECT key FROM platform.idempotency`, &keys}, {`SELECT id FROM platform.instances`, &ids}} {
		rows, _ := e.owner.Query(context.Background(), q.sql)
		*q.out, _ = pgx.CollectRows(rows, pgx.RowTo[string])
	}
	if !slices.Equal(keys, []string{"new"}) || !slices.Equal(ids, []string{"here"}) {
		t.Fatalf("kept %v and %v", keys, ids)
	}
}

func TestHealthReportsLagDepthAndDeadJobs(t *testing.T) {
	t.Parallel()
	e := setup(t)
	first := e.event(t, "a", 0)
	e.exec(t, `UPDATE platform.events SET created_at = now() - interval '2 hours' WHERE position = $1`, first)
	e.cursorAt(t, "caught-up", "a", first)
	e.exec(t, `INSERT INTO platform.event_cursors (subscriber, event_type, txid, position) VALUES ('behind', 'a', '0', 0)`)
	e.event(t, "a", 0) // a second event: caught-up still has 1 pending
	e.exec(t, `INSERT INTO river.river_job (kind, args, max_attempts, queue, state, scheduled_at, finalized_at) VALUES
		('billing.x', '{}', 25, 'default', 'available', now() - interval '90 seconds', NULL),
		('billing.x', '{}', 25, 'default', 'available', now(), NULL),
		('mail.send', '{}', 25, 'external', 'available', now() - interval '5 seconds', NULL),
		('billing.x', '{}', 25, 'default', 'cancelled', now(), now() - interval '5 minutes'),
		('billing.x', '{}', 25, 'default', 'discarded', now(), now() - interval '3 hours')`)

	r, err := housekeeping.Health(context.Background(), e.platform)
	if err != nil {
		t.Fatal(err)
	}
	subs := map[string]housekeeping.SubscriberHealth{}
	for _, s := range r.Subscribers {
		subs[s.Name] = s
	}
	if b := subs["behind"]; b.Pending != 2 || b.Lag < 2*time.Hour-time.Minute {
		t.Fatalf("behind: %+v, want 2 pending and about 2h of lag", b)
	}
	if c := subs["caught-up"]; c.Pending != 1 || c.Lag > time.Minute {
		t.Fatalf("caught-up: %+v, want 1 pending and little lag", c)
	}
	if len(r.Queues) != 2 || r.Queues[0].Queue != "default" || r.Queues[0].Available != 2 || r.Queues[0].OldestAge < 80*time.Second {
		t.Fatalf("queues: %+v", r.Queues)
	}
	if len(r.Dead) != 1 || r.Dead[0].State != "cancelled" || r.Dead[0].Count != 1 {
		t.Fatalf("dead jobs in the last hour: %+v, want the one cancelled job", r.Dead)
	}
}

func TestRegisterSchedulesBothJobs(t *testing.T) {
	t.Parallel()
	e := setup(t)
	q := jobs.New(slog.New(slog.DiscardHandler), time.Now)
	periodic := housekeeping.Register(q, e.platform, housekeeping.Options{}, slog.New(slog.DiscardHandler))
	var names []string
	for _, p := range periodic {
		names = append(names, p.Name)
	}
	if !slices.Equal(names, []string{"platform.retention", "platform.queue_health"}) || !slices.Contains(q.Kinds(), "platform.retention") {
		t.Fatalf("periodic %v, kinds %v", names, q.Kinds())
	}
}
