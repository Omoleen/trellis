package httpapi

import (
	"time"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/examples/shop/internal/domains/billing/features/invoices"
	"github.com/omoleen/trellis/examples/shop/internal/domains/billing/features/overview"
)

type lineDTO struct {
	SKU       string `json:"sku"`
	Quantity  int32  `json:"quantity"`
	UnitCents int64  `json:"unit_cents"`
}

type invoiceDTO struct {
	ID         uuid.UUID `json:"id"`
	OrderID    uuid.UUID `json:"order_id"`
	Status     string    `json:"status"`
	TotalCents int64     `json:"total_cents"`
	Currency   string    `json:"currency"`
	CreatedAt  time.Time `json:"created_at"`
	Lines      []lineDTO `json:"lines"`
}

func toInvoice(i invoices.Invoice) invoiceDTO {
	lines := make([]lineDTO, len(i.Lines))
	for n, l := range i.Lines {
		lines[n] = lineDTO{SKU: l.SKU, Quantity: l.Quantity, UnitCents: l.UnitCents}
	}
	return invoiceDTO{ID: i.ID, OrderID: i.OrderID, Status: string(i.Status), TotalCents: i.TotalCents,
		Currency: i.Currency, CreatedAt: i.CreatedAt, Lines: lines}
}

type summaryDTO struct {
	ID         uuid.UUID `json:"id"`
	OrderID    uuid.UUID `json:"order_id"`
	Status     string    `json:"status"`
	TotalCents int64     `json:"total_cents"`
	Currency   string    `json:"currency"`
	Lines      int32     `json:"line_count"`
	CreatedAt  time.Time `json:"created_at"`
}

func toSummary(s overview.InvoiceSummary) summaryDTO {
	return summaryDTO{ID: s.ID, OrderID: s.OrderID, Status: s.Status, TotalCents: s.TotalCents,
		Currency: s.Currency, Lines: s.Lines, CreatedAt: s.CreatedAt}
}
