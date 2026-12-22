package invoices

import "github.com/google/uuid"

// SendInvoiceEmail sends the invoice to the customer. An external job (J3):
// it runs outside a transaction and passes its job ID as the idempotency key.
type SendInvoiceEmail struct {
	InvoiceID uuid.UUID `json:"invoice_id"`
}

func (SendInvoiceEmail) Kind() string { return "billing.send_invoice_email" }
