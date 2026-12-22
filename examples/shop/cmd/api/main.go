// Command api runs the shop's HTTP API (REST).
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
	cfg, err := config.Load("api", version)
	if err != nil {
		fmt.Fprintln(os.Stderr, "configuration:", err)
		os.Exit(2)
	}
	if err := app.RunAPI(context.Background(), cfg); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
