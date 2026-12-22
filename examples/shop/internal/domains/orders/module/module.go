// Package module builds orders and mounts its ways in.
package module

import (
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/events"
	"github.com/omoleen/trellis/httpx"
	"github.com/omoleen/trellis/idempotency"
	"github.com/omoleen/trellis/jobs"

	"github.com/omoleen/trellis/examples/shop/internal/domains/orders/features/orders"
	"github.com/omoleen/trellis/examples/shop/internal/domains/orders/transport"
	"github.com/omoleen/trellis/examples/shop/internal/domains/orders/transport/httpapi"
	"github.com/omoleen/trellis/examples/shop/internal/domains/orders/transport/tasks"
)

type Deps struct {
	Pool        *pgxpool.Pool
	Replicas    *database.ReplicaSet
	Strict      bool
	Bus         *events.Bus
	Idempotency *idempotency.Store
	Billing     orders.Billing // the port, wired by the app (clients.NewBilling)
	Logger      *slog.Logger
}

type Module struct {
	f    transport.Features
	deps Deps
}

func New(d Deps) *Module {
	tx := database.NewTxManager(d.Pool, d.Replicas, "orders_rw", d.Strict)
	return &Module{deps: d, f: transport.Features{
		Tx:     tx,
		Orders: orders.NewService(tx, orders.NewRepository(tx), d.Bus, d.Billing),
	}}
}

func (m *Module) Name() string { return "orders" }

// Orders is the orders service, for the app's own commands (cmd/seed).
func (m *Module) Orders() *orders.Service { return m.f.Orders }

func (m *Module) MountHTTP(r httpx.Router) {
	httpapi.Register(r, m.f, m.deps.Idempotency, m.deps.Logger)
}

func (m *Module) RegisterWorkers(reg *jobs.Registry, bus *events.Bus) { tasks.Register(reg, bus, m.f) }
