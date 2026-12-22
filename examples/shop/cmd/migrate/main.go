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

func run(ctx context.Context, cfg config.Config, cmd string) (err error) {
	i, err := app.NewInfra(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { err = joinClose(err, i.Close(context.WithoutCancel(ctx))) }()
	backfill.InlineBudget = cfg.BackfillInline
	if cmd == "backfill" {
		return migrate.Backfill(ctx, i.OwnerDB)
	}
	return migrate.Up(ctx, i.OwnerDB, migrations.FS)
}

func joinClose(err, closeErr error) error {
	if err != nil {
		return err
	}
	return closeErr
}
