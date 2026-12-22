package tasks

import (
	"context"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/events"

	"github.com/omoleen/trellis/examples/shop/internal/domains/billing"
)

func (k tasks) onInvoiceCreated(ctx context.Context, p auth.Principal, e events.Envelope) error {
	ev, err := events.Decode[billing.InvoiceCreatedV1](e)
	if err != nil {
		return err
	}
	return k.f.Orders.MarkInvoiced(ctx, p, ev.OrderID, ev.InvoiceID)
}
