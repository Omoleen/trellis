package invoices

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/database"

	invoicesdb "github.com/omoleen/trellis/examples/shop/internal/domains/billing/features/invoices/db"
)

// Repository is the only writer of billing.invoices and billing.invoice_lines (D1).
type Repository struct{ tx *database.TxManager }

func NewRepository(tx *database.TxManager) *Repository { return &Repository{tx: tx} }

func (r *Repository) q(ctx context.Context) *invoicesdb.Queries {
	return invoicesdb.New(r.tx.Conn(ctx))
}

// Create inserts the invoice and its lines. created is false when the order
// already has an invoice (a redelivered event): nothing is written.
func (r *Repository) Create(ctx context.Context, i Invoice) (out Invoice, created bool, err error) {
	row, err := r.q(ctx).CreateInvoice(ctx, invoicesdb.CreateInvoiceParams{
		TenantID: i.TenantID, ID: i.ID, OrderID: i.OrderID, TotalCents: i.TotalCents, Currency: i.Currency,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return Invoice{}, false, nil
	}
	if err != nil {
		return Invoice{}, false, err
	}
	p := invoicesdb.CreateInvoiceLinesParams{TenantID: i.TenantID, InvoiceID: i.ID}
	for n, l := range i.Lines {
		p.Lines = append(p.Lines, int32(n+1))
		p.Skus = append(p.Skus, l.SKU)
		p.Quantities = append(p.Quantities, l.Quantity)
		p.UnitCents = append(p.UnitCents, l.UnitCents)
	}
	if err := r.q(ctx).CreateInvoiceLines(ctx, p); err != nil {
		return Invoice{}, false, err
	}
	out = fromRow(row)
	out.Lines = i.Lines
	return out, true, nil
}

// Status is the invoice's status alone: what a job re-reads before acting (J11).
func (r *Repository) Status(ctx context.Context, id uuid.UUID) (Status, error) {
	s, err := r.q(ctx).InvoiceStatus(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", apperr.NotFound("invoice not found")
	}
	return Status(s), err
}

// Void writes a voided invoice if nobody changed it since it was read (D6).
func (r *Repository) Void(ctx context.Context, i Invoice) (Invoice, error) {
	row, err := r.q(ctx).VoidInvoice(ctx, invoicesdb.VoidInvoiceParams{ID: i.ID, Version: i.Version})
	if errors.Is(err, pgx.ErrNoRows) {
		return Invoice{}, apperr.Stale("invoice was modified; reload and retry")
	}
	if err != nil {
		return Invoice{}, err
	}
	return r.withLines(ctx, fromRow(row))
}

func (r *Repository) Get(ctx context.Context, id uuid.UUID) (Invoice, error) {
	return r.one(ctx, func(q *invoicesdb.Queries) (invoicesdb.BillingInvoice, error) { return q.GetInvoice(ctx, id) })
}

// GetForUpdate locks the invoice for a check-then-act change (D6).
func (r *Repository) GetForUpdate(ctx context.Context, id uuid.UUID) (Invoice, error) {
	return r.one(ctx, func(q *invoicesdb.Queries) (invoicesdb.BillingInvoice, error) { return q.GetInvoiceForUpdate(ctx, id) })
}

func (r *Repository) ByOrder(ctx context.Context, orderID uuid.UUID) (Invoice, error) {
	return r.one(ctx, func(q *invoicesdb.Queries) (invoicesdb.BillingInvoice, error) {
		return q.GetInvoiceByOrder(ctx, orderID)
	})
}

func (r *Repository) one(ctx context.Context, get func(*invoicesdb.Queries) (invoicesdb.BillingInvoice, error)) (Invoice, error) {
	row, err := get(r.q(ctx))
	if errors.Is(err, pgx.ErrNoRows) {
		return Invoice{}, apperr.NotFound("invoice not found")
	}
	if err != nil {
		return Invoice{}, err
	}
	return r.withLines(ctx, fromRow(row))
}

func (r *Repository) withLines(ctx context.Context, i Invoice) (Invoice, error) {
	rows, err := r.q(ctx).InvoiceLines(ctx, i.ID)
	if err != nil {
		return Invoice{}, err
	}
	for _, l := range rows {
		i.Lines = append(i.Lines, Line{SKU: l.Sku, Quantity: l.Quantity, UnitCents: l.UnitCents})
	}
	return i, nil
}

// fromRow keeps sqlc's row types inside the repository (D3).
func fromRow(r invoicesdb.BillingInvoice) Invoice {
	return Invoice{TenantID: r.TenantID, ID: r.ID, OrderID: r.OrderID, Status: Status(r.Status),
		TotalCents: r.TotalCents, Currency: r.Currency, Version: r.Version, CreatedAt: r.CreatedAt}
}
