package app

import (
	"context"
	"log/slog"

	"github.com/omoleen/trellis/examples/shop/internal/domains/billing/features/invoices"
)

// logMailer stands in for a mail provider: it logs what it would send. A
// real one calls the provider with httpclient.External and passes the
// idempotency key, so a retried job never sends twice.
type logMailer struct{ logger *slog.Logger }

func (m logMailer) SendInvoice(ctx context.Context, idempotencyKey string, i invoices.Invoice) error {
	m.logger.InfoContext(ctx, "invoice email sent", "invoice_id", i.ID, "total_cents", i.TotalCents, "idempotency_key", idempotencyKey)
	return nil
}
