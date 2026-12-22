// Package tasks holds orders' event subscriptions.
package tasks

import (
	"github.com/omoleen/trellis/events"
	"github.com/omoleen/trellis/jobs"

	"github.com/omoleen/trellis/examples/shop/internal/domains/billing"
	"github.com/omoleen/trellis/examples/shop/internal/domains/orders"
	"github.com/omoleen/trellis/examples/shop/internal/domains/orders/transport"
)

type tasks struct{ f transport.Features }

// Register lists every orders job kind and subscription, one line each (L12).
func Register(_ *jobs.Registry, bus *events.Bus, f transport.Features) {
	k := tasks{f: f}
	bus.Subscribe(events.Subscription{EventType: billing.InvoiceCreatedV1{}.EventType(), Name: "orders.on_invoice_created",
		Tx: f.Tx, Permissions: []string{orders.PermOrdersWrite}, Handle: k.onInvoiceCreated})
}
