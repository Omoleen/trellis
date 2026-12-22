package app

import (
	"github.com/omoleen/trellis/jobs"
	"github.com/omoleen/trellis/module"

	billingmodule "github.com/omoleen/trellis/examples/shop/internal/domains/billing/module"
	"github.com/omoleen/trellis/examples/shop/internal/domains/orders/clients"
	ordersfeature "github.com/omoleen/trellis/examples/shop/internal/domains/orders/features/orders"
	ordersmodule "github.com/omoleen/trellis/examples/shop/internal/domains/orders/module"
)

// Modules builds the domains in dependency order and wires their ports:
// orders reads billing through clients.NewBilling.
func Modules(i *Infra) []module.Module {
	strict := func(domain string) bool {
		for _, d := range i.Config.StrictDomains {
			if d == domain {
				return true
			}
		}
		return false
	}
	billing := billingmodule.New(billingmodule.Deps{
		Pool: i.DB, Strict: strict("billing"), Queue: i.Queue, Bus: i.Events,
		Idempotency: i.Idempotency, Mailer: logMailer{logger: i.Logger}, Logger: i.Logger,
	})
	orders := ordersmodule.New(ordersmodule.Deps{
		Pool: i.DB, Strict: strict("orders"), Bus: i.Events,
		Idempotency: i.Idempotency, Billing: clients.NewBilling(billing.Invoices()), Logger: i.Logger,
	})
	return []module.Module{billing, orders}
}

// RegisterWorkers lets every module register its job handlers and
// subscriptions. Both binaries do it: the API enqueues and publishes the
// same kinds the worker runs.
func RegisterWorkers(i *Infra, mods []module.Module) *jobs.Registry {
	reg := &jobs.Registry{Queue: i.Queue}
	for _, m := range mods {
		if wm, ok := m.(module.WorkerModule); ok {
			wm.RegisterWorkers(reg, i.Events)
		}
	}
	return reg
}

// OrdersService finds the orders module's service (cmd/seed).
func OrdersService(mods []module.Module) *ordersfeature.Service {
	for _, m := range mods {
		if om, ok := m.(*ordersmodule.Module); ok {
			return om.Orders()
		}
	}
	return nil
}
