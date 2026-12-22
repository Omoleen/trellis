package orders

import (
	"context"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/auth"
)

// InvoiceSummary is what orders needs to know about an order's invoice.
type InvoiceSummary struct {
	ID         uuid.UUID
	Status     string
	TotalCents int64
	Currency   string
}

// Billing is orders' port to the billing domain, implemented in clients/.
// It is called outside transactions only (L11): it reads, never writes.
type Billing interface {
	// InvoiceFor returns the order's invoice; found is false before billing
	// has created it.
	InvoiceFor(ctx context.Context, p auth.Principal, orderID uuid.UUID) (summary InvoiceSummary, found bool, err error)
}
