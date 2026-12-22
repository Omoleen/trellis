// Package migrate is the engine behind an app's cmd/migrate (M1-M6): one
// numbered sequence of schema files and Go data migrations, applied one at a
// time, with dependent schema files waiting for the backfills they need.
package migrate

import (
	"bufio"
	"context"
	"database/sql"
	"fmt"
	"io/fs"
	"strings"
	"time"

	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"github.com/omoleen/trellis/database/backfill"
)

// waitPoll is how often a run waiting on a backfill held by another process
// checks again.
var waitPoll = 2 * time.Second

// Up applies every pending migration. fsys holds the app's *.sql files (Go
// data migrations register themselves when the migrations package is
// imported). db connects as app_owner.
func Up(ctx context.Context, db *sql.DB, fsys fs.FS) error {
	p, err := newProvider(db, fsys)
	if err != nil {
		return err
	}
	for {
		next, err := nextPending(ctx, p)
		if err != nil {
			return err
		}
		if next == nil {
			return nil
		}
		if err := step(ctx, p, db, fsys, next); err != nil {
			return err
		}
	}
}

func newProvider(db *sql.DB, fsys fs.FS) (*goose.Provider, error) {
	// Another migrate run holds the lock: retry every second, for up to 5 minutes.
	locker, err := lock.NewPostgresSessionLocker(lock.WithLockTimeout(1, 300))
	if err != nil {
		return nil, err
	}
	return goose.NewProvider(goose.DialectPostgres, db, fsys, goose.WithSessionLocker(locker))
}

// step applies next, which was pending when it was read, after the backfills
// it requires are done. Another run may have applied next since: then step
// applies nothing (UpTo, not UpByOne, which would apply the version after
// next without checking its backfills).
func step(ctx context.Context, p *goose.Provider, db *sql.DB, fsys fs.FS, next *goose.Source) error {
	if next.Type == goose.TypeSQL {
		reqs, err := requires(fsys, next.Path)
		if err != nil {
			return err
		}
		for _, name := range reqs {
			if err := complete(ctx, db, name); err != nil {
				return fmt.Errorf("%s requires %s: %w", next.Path, name, err)
			}
		}
	}
	_, err := p.UpTo(ctx, next.Version)
	return err
}

// Backfill drives every pending backfill to completion, in migration order:
// the post-deploy backfill Job.
func Backfill(ctx context.Context, db *sql.DB) error {
	for {
		name, ok, err := backfill.NextPending(ctx, db)
		if err != nil || !ok {
			return err
		}
		if err := complete(ctx, db, name); err != nil {
			return err
		}
	}
}

// complete drives the backfill until it is done, waiting while another
// process holds its lease.
func complete(ctx context.Context, db *sql.DB, name string) error {
	holder := backfill.Holder()
	for {
		done, err := backfill.Drive(ctx, db, name, holder, 0)
		if err != nil || done {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(waitPoll):
		}
	}
}

func nextPending(ctx context.Context, p *goose.Provider) (*goose.Source, error) {
	statuses, err := p.Status(ctx)
	if err != nil {
		return nil, err
	}
	for _, s := range statuses {
		if s.State == goose.StatePending {
			return s.Source, nil
		}
	}
	return nil, nil
}

// requires reads the -- +require-backfill lines at the top of a schema file
// (M5), before its first statement.
func requires(fsys fs.FS, path string) ([]string, error) {
	f, err := fsys.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }() // read-only
	var names []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if name, ok := strings.CutPrefix(line, "-- +require-backfill "); ok {
			names = append(names, strings.TrimSpace(name))
			continue
		}
		if strings.HasPrefix(line, "--") {
			continue
		}
		break
	}
	return names, sc.Err()
}
