package httpapi

import (
	"time"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/examples/shop/internal/domains/orders/features/orders"
)

type lineDTO struct {
	SKU       string `json:"sku"`
	Quantity  int32  `json:"quantity"`
	UnitCents int64  `json:"unit_cents"`
}

type placeOrderRequest struct {
	CustomerID uuid.UUID `json:"customer_id"`
	Lines      []lineDTO `json:"lines"`
}

type invoiceDTO struct {
	ID         uuid.UUID `json:"id"`
	Status     string    `json:"status"`
	TotalCents int64     `json:"total_cents"`
	Currency   string    `json:"currency"`
}

type orderDTO struct {
	ID         uuid.UUID   `json:"id"`
	CustomerID uuid.UUID   `json:"customer_id"`
	Status     string      `json:"status"`
	TotalCents int64       `json:"total_cents"`
	CreatedAt  time.Time   `json:"created_at"`
	Lines      []lineDTO   `json:"lines"`
	Invoice    *invoiceDTO `json:"invoice,omitempty"`
}

func toOrder(o orders.Order, inv *orders.InvoiceSummary) orderDTO {
	out := orderDTO{ID: o.ID, CustomerID: o.CustomerID, Status: string(o.Status), TotalCents: o.TotalCents, CreatedAt: o.CreatedAt}
	for _, l := range o.Lines {
		out.Lines = append(out.Lines, lineDTO{SKU: l.SKU, Quantity: l.Quantity, UnitCents: l.UnitCents})
	}
	if inv != nil {
		out.Invoice = &invoiceDTO{ID: inv.ID, Status: inv.Status, TotalCents: inv.TotalCents, Currency: inv.Currency}
	}
	return out
}
