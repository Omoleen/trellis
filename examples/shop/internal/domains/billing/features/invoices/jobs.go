package invoices

import "github.com/google/uuid"

// SendInvoiceEmail sends the invoice to the customer. An external job (J3):
// it runs outside a transaction and passes its job ID as the idempotency key.
type SendInvoiceEmail struct {
	InvoiceID  uuid.UUID `json:"invoice_id"`
	TotalCents int64     `json:"total_cents"` // what the email shows, set when enqueued (J11)
	Currency   string    `json:"currency"`
}

func (SendInvoiceEmail) Kind() string { return "billing.send_invoice_email" }
