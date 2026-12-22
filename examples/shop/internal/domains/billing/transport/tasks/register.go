// Package tasks holds billing's job handlers and event subscriptions.
package tasks

import (
	"github.com/omoleen/trellis/events"
	"github.com/omoleen/trellis/jobs"

	"github.com/omoleen/trellis/examples/shop/internal/domains/billing"
	"github.com/omoleen/trellis/examples/shop/internal/domains/billing/transport"
	"github.com/omoleen/trellis/examples/shop/internal/domains/orders"
)

type tasks struct{ f transport.Features }

// Register lists every billing job kind and subscription, one line each (L12).
func Register(reg *jobs.Registry, bus *events.Bus, f transport.Features) {
	k := tasks{f: f}
	jobs.Handle(reg.Queue, jobs.HandlerOptions{Tx: f.Tx, Permissions: []string{billing.PermInvoicesRead}, External: true, Queue: "external"}, k.sendInvoiceEmail)
	bus.Subscribe(events.Subscription{EventType: orders.OrderPlacedV1{}.EventType(), Name: "billing.on_order_placed",
		Tx: f.Tx, Permissions: []string{billing.PermInvoicesWrite}, Handle: k.onOrderPlaced})
}
