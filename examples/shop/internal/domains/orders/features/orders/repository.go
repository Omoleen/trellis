package orders

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/database"

	ordersdb "github.com/omoleen/trellis/examples/shop/internal/domains/orders/features/orders/db"
)

type Repository struct{ tx *database.TxManager }

func NewRepository(tx *database.TxManager) *Repository { return &Repository{tx: tx} }

func (r *Repository) q(ctx context.Context) *ordersdb.Queries { return ordersdb.New(r.tx.Conn(ctx)) }

func (r *Repository) Create(ctx context.Context, o Order) (Order, error) {
	row, err := r.q(ctx).CreateOrder(ctx, ordersdb.CreateOrderParams{
		TenantID: o.TenantID, ID: o.ID, CustomerID: o.CustomerID, TotalCents: o.TotalCents,
	})
	if err != nil {
		return Order{}, err
	}
	p := ordersdb.CreateOrderLinesParams{TenantID: o.TenantID, OrderID: o.ID}
	for n, l := range o.Lines {
		p.Lines = append(p.Lines, int32(n+1))
		p.Skus = append(p.Skus, l.SKU)
		p.Quantities = append(p.Quantities, l.Quantity)
		p.UnitCents = append(p.UnitCents, l.UnitCents)
	}
	if err := r.q(ctx).CreateOrderLines(ctx, p); err != nil {
		return Order{}, err
	}
	out := fromRow(row)
	out.Lines = o.Lines
	return out, nil
}

func (r *Repository) Get(ctx context.Context, id uuid.UUID) (Order, error) {
	row, err := r.q(ctx).GetOrder(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return Order{}, apperr.NotFound("order not found")
	}
	if err != nil {
		return Order{}, err
	}
	o := fromRow(row)
	lines, err := r.q(ctx).OrderLines(ctx, id)
	if err != nil {
		return Order{}, err
	}
	for _, l := range lines {
		o.Lines = append(o.Lines, Line{SKU: l.Sku, Quantity: l.Quantity, UnitCents: l.UnitCents})
	}
	return o, nil
}

// MarkInvoiced records the order's invoice. changed is false when the order
// was already invoiced (a redelivered event).
func (r *Repository) MarkInvoiced(ctx context.Context, id, invoiceID uuid.UUID) (changed bool, err error) {
	_, err = r.q(ctx).MarkInvoiced(ctx, ordersdb.MarkInvoicedParams{ID: id, InvoiceID: uuid.NullUUID{UUID: invoiceID, Valid: true}})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func fromRow(r ordersdb.OrdersOrder) Order {
	return Order{TenantID: r.TenantID, ID: r.ID, CustomerID: r.CustomerID, Status: Status(r.Status),
		TotalCents: r.TotalCents, InvoiceID: r.InvoiceID, Version: r.Version, CreatedAt: r.CreatedAt}
}
