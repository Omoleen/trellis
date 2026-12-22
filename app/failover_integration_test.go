//go:build integration

package app_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/omoleen/trellis/testkit"
)

// §11.7a, scheduler leader dies: its lock connection is terminated
// (pg_terminate_backend) while its process keeps running. Another replica
// takes over, the old leader notices and stands by, and every window is
// still enqueued once.
func TestASchedulerWhoseLockConnectionDiesIsReplaced(t *testing.T) {
	t.Parallel()
	db := pg.DB(t)
	p := pool(t, db.AppURL)
	owner := pool(t, db.OwnerURL)
	var logs lockedBuffer
	first := scheduler(t, p, &logs)
	testkit.Eventually(t, 15*time.Second, func() (bool, error) { return strings.Contains(logs.String(), "scheduler: leading"), nil })
	second := scheduler(t, p, &logs)
	t.Cleanup(func() { stop(t, first, second) })

	var killed bool
	if err := owner.QueryRow(context.Background(), `
		SELECT pg_terminate_backend(pid) FROM pg_locks
		WHERE locktype = 'advisory' AND granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`).
		Scan(&killed); err != nil || !killed {
		t.Fatalf("terminating the leader's lock connection: %v %v", killed, err)
	}
	testkit.Eventually(t, 30*time.Second, func() (bool, error) {
		s := logs.String()
		return strings.Count(s, "scheduler: leading") == 2 && strings.Contains(s, "lost or could not take leadership"), nil
	})
	_, before := windows(t, p)
	testkit.Eventually(t, 15*time.Second, func() (bool, error) { _, n := windows(t, p); return n >= before+2, nil })
	if total, distinct := windows(t, p); total != distinct {
		t.Fatalf("%d jobs for %d windows: a window was enqueued twice across the failover", total, distinct)
	}
	var holders int
	if err := owner.QueryRow(context.Background(), `
		SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted
		AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`).Scan(&holders); err != nil || holders != 1 {
		t.Fatalf("%d replicas hold the scheduler lock, want 1 (%v)", holders, err)
	}
}
