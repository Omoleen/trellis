// Package module builds billing and mounts its ways in.
package module

import (
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/events"
	"github.com/omoleen/trellis/httpx"
	"github.com/omoleen/trellis/idempotency"
	"github.com/omoleen/trellis/jobs"

	"github.com/omoleen/trellis/examples/shop/internal/domains/billing/features/invoices"
	"github.com/omoleen/trellis/examples/shop/internal/domains/billing/features/overview"
	"github.com/omoleen/trellis/examples/shop/internal/domains/billing/transport"
	"github.com/omoleen/trellis/examples/shop/internal/domains/billing/transport/httpapi"
	"github.com/omoleen/trellis/examples/shop/internal/domains/billing/transport/tasks"
)

// Deps is what billing needs from the app.
type Deps struct {
	Pool        *pgxpool.Pool
	Replicas    *database.ReplicaSet
	Strict      bool
	Queue       *jobs.Queue
	Bus         *events.Bus
	Idempotency *idempotency.Store
	Mailer      invoices.Mailer
	Logger      *slog.Logger
}

type Module struct {
	f    transport.Features
	deps Deps
}

func New(d Deps) *Module {
	tx := database.NewTxManager(d.Pool, d.Replicas, "billing_rw", d.Strict)
	return &Module{deps: d, f: transport.Features{
		Tx:       tx,
		Invoices: invoices.NewService(tx, invoices.NewRepository(tx), d.Queue, d.Bus, d.Mailer),
		Overview: overview.NewSelector(tx),
	}}
}

func (m *Module) Name() string { return "billing" }

// Invoices is billing's public API for other domains' ports.
func (m *Module) Invoices() *invoices.Service { return m.f.Invoices }

func (m *Module) MountHTTP(r httpx.Router) {
	httpapi.Register(r, m.f, m.deps.Idempotency, m.deps.Logger)
}

func (m *Module) RegisterWorkers(reg *jobs.Registry, bus *events.Bus) {
	tasks.Register(reg, bus, m.f)
}
