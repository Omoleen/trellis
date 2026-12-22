package tasks

import (
	"context"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/events"
	"github.com/omoleen/trellis/jobs"

	"github.com/omoleen/trellis/examples/shop/internal/domains/billing/features/invoices"
	"github.com/omoleen/trellis/examples/shop/internal/domains/orders"
)

func (k tasks) sendInvoiceEmail(ctx context.Context, p auth.Principal, job jobs.Job[invoices.SendInvoiceEmail]) error {
	return k.f.Invoices.SendInvoiceEmail(ctx, p, job.Args.InvoiceID, job.ID.String())
}

func (k tasks) onOrderPlaced(ctx context.Context, p auth.Principal, e events.Envelope) error {
	ev, err := events.Decode[orders.OrderPlacedV1](e)
	if err != nil {
		return err
	}
	lines := make([]invoices.Line, len(ev.Lines))
	for i, l := range ev.Lines {
		lines[i] = invoices.Line{SKU: l.SKU, Quantity: l.Quantity, UnitCents: l.UnitCents}
	}
	_, err = k.f.Invoices.CreateForOrder(ctx, p, ev.OrderID, lines, ev.Currency)
	return err
}
