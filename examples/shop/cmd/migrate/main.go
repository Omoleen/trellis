// Command migrate applies the migrations (migrate up), or drives every
// pending backfill to completion (migrate backfill, the post-deploy Job).
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/omoleen/trellis/database/backfill"
	"github.com/omoleen/trellis/migrate"

	"github.com/omoleen/trellis/examples/shop/internal/app"
	"github.com/omoleen/trellis/examples/shop/internal/config"
	"github.com/omoleen/trellis/examples/shop/migrations"
)

var version = "dev"

func main() {
	if len(os.Args) != 2 || (os.Args[1] != "up" && os.Args[1] != "backfill") {
		fmt.Fprintln(os.Stderr, "usage: migrate up | backfill")
		os.Exit(2)
	}
	cfg, err := config.Load("migrate", version)
	if err != nil {
		fmt.Fprintln(os.Stderr, "configuration:", err)
		os.Exit(2)
	}
	// SIGTERM stops cleanly: the batch in progress commits or rolls back.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg config.Config, cmd string) error {
	i, err := app.NewInfra(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() {
		// The migration's result is the exit code: a pending telemetry flush
		// that fails (collector down) is reported, not a failed migration.
		if cerr := i.Close(context.WithoutCancel(ctx)); cerr != nil {
			fmt.Fprintln(os.Stderr, "closing:", cerr)
		}
	}()
	backfill.InlineBudget = cfg.BackfillInline
	if cmd == "backfill" {
		return migrate.Backfill(ctx, i.OwnerDB)
	}
	if err := migrate.Up(ctx, i.OwnerDB, migrations.FS); err != nil {
		return err
	}
	if cfg.Env == "local" {
		// Local only (BASE §10.5): the app logs in as app_rw with a known
		// password. Elsewhere credentials come from the secret manager.
		_, err = i.OwnerDB.ExecContext(ctx, `ALTER ROLE app_rw PASSWORD 'local'`)
	}
	return err
}
