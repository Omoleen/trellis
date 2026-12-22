// Command seed loads reference data (none yet), and with --sample a sample
// tenant's orders, through the services, so every rule applies as usual.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/auth"

	"github.com/omoleen/trellis/examples/shop/internal/app"
	"github.com/omoleen/trellis/examples/shop/internal/config"
	"github.com/omoleen/trellis/examples/shop/internal/domains/orders"
	ordersfeature "github.com/omoleen/trellis/examples/shop/internal/domains/orders/features/orders"
)

var version = "dev"

// SampleTenant is the tenant --sample fills; `make token TENANT=...` uses it.
var SampleTenant = uuid.MustParse("00000000-0000-4000-8000-000000000001")

func main() {
	sample := flag.Bool("sample", false, "also create a sample tenant's orders")
	flag.Parse()
	cfg, err := config.Load("seed", version)
	if err != nil {
		fmt.Fprintln(os.Stderr, "configuration:", err)
		os.Exit(2)
	}
	if err := run(context.Background(), cfg, *sample); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg config.Config, sample bool) (err error) {
	if !sample {
		fmt.Println("no reference data to load")
		return nil
	}
	if cfg.Env != "local" {
		return fmt.Errorf("--sample runs only with APP_ENV=local")
	}
	i, err := app.NewInfra(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := i.Close(context.WithoutCancel(ctx)); err == nil {
			err = cerr
		}
	}()
	mods := app.Modules(i)
	app.RegisterWorkers(i, mods)
	if err := i.Attach(nil); err != nil {
		return err
	}
	svc := app.OrdersService(mods)
	p := auth.System("seed", SampleTenant, uuid.Nil, orders.PermOrdersWrite)
	for n, lines := range [][]ordersfeature.Line{
		{{SKU: "TEA-1", Quantity: 2, UnitCents: 450}},
		{{SKU: "MUG-3", Quantity: 1, UnitCents: 1200}, {SKU: "TEA-1", Quantity: 1, UnitCents: 450}},
		{{SKU: "KETTLE-2", Quantity: 1, UnitCents: 3900}},
	} {
		o, err := svc.Place(ctx, p, uuid.NewSHA1(SampleTenant, fmt.Appendf(nil, "customer-%d", n)), lines)
		if err != nil {
			return err
		}
		fmt.Println("placed order", o.ID, "for tenant", SampleTenant)
	}
	return nil
}
