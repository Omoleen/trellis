// Command worker runs the shop's worker: queue consumer, scheduler and event dispatcher.
package main

import (
	"context"
	"fmt"
	"os"

	"github.com/omoleen/trellis/examples/shop/internal/app"
	"github.com/omoleen/trellis/examples/shop/internal/config"
)

var version = "dev" // set with -ldflags "-X main.version=..."

func main() {
	cfg, err := config.Load("worker", version)
	if err != nil {
		fmt.Fprintln(os.Stderr, "configuration:", err)
		os.Exit(2)
	}
	if err := app.RunWorker(context.Background(), cfg); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
