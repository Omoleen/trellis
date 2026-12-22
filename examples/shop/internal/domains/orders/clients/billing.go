// Package clients implements orders' ports over other domains.
package clients

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/auth"

	"github.com/omoleen/trellis/examples/shop/internal/domains/billing/features/invoices"
	"github.com/omoleen/trellis/examples/shop/internal/domains/orders/features/orders"
)

// Billing is the in-process adapter for orders' billing port. After an
// extraction the same port gets an RPC adapter; callers do not change.
type Billing struct{ invoices *invoices.Service }

func NewBilling(s *invoices.Service) *Billing { return &Billing{invoices: s} }

var _ orders.Billing = (*Billing)(nil)

func (b *Billing) InvoiceFor(ctx context.Context, p auth.Principal, orderID uuid.UUID) (orders.InvoiceSummary, bool, error) {
	inv, err := b.invoices.ForOrder(ctx, p, orderID)
	if errors.Is(err, apperr.ErrNotFound) {
		return orders.InvoiceSummary{}, false, nil
	}
	if err != nil {
		return orders.InvoiceSummary{}, false, err
	}
	return orders.InvoiceSummary{ID: inv.ID, Status: string(inv.Status), TotalCents: inv.TotalCents, Currency: inv.Currency}, true, nil
}
