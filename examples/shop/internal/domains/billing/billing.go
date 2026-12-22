// Package billing holds what the billing domain's features share, and the
// events it publishes: its contracts with other domains (golden files in
// testdata/events).
package billing

import "github.com/google/uuid"

// InvoiceCreatedV1 is published when an invoice is created for an order.
type InvoiceCreatedV1 struct {
	InvoiceID  uuid.UUID `json:"invoice_id"`
	OrderID    uuid.UUID `json:"order_id"`
	TotalCents int64     `json:"total_cents"`
	Currency   string    `json:"currency"`
}

func (InvoiceCreatedV1) EventType() string  { return "billing.invoice.created" }
func (InvoiceCreatedV1) SchemaVersion() int { return 1 }

// InvoiceVoidedV1 is published when an invoice is voided.
type InvoiceVoidedV1 struct {
	InvoiceID uuid.UUID `json:"invoice_id"`
	OrderID   uuid.UUID `json:"order_id"`
}

func (InvoiceVoidedV1) EventType() string  { return "billing.invoice.voided" }
func (InvoiceVoidedV1) SchemaVersion() int { return 1 }

// Permissions billing checks.
const (
	PermInvoicesRead  = "billing.invoices.read"
	PermInvoicesWrite = "billing.invoices.write"
	PermInvoicesVoid  = "billing.invoices.void"
)
