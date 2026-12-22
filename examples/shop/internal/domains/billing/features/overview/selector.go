package overview

import (
	"context"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/paging"

	"github.com/omoleen/trellis/examples/shop/internal/domains/billing"
	overviewdb "github.com/omoleen/trellis/examples/shop/internal/domains/billing/features/overview/db"
)

type Selector struct{ tx *database.TxManager }

func NewSelector(tx *database.TxManager) *Selector { return &Selector{tx: tx} }

// Invoices lists the tenant's invoices, newest first.
func (s *Selector) Invoices(ctx context.Context, p auth.Principal, req paging.Request) (paging.Page[InvoiceSummary], error) {
	if !p.HasPermission(billing.PermInvoicesRead) {
		return paging.Page[InvoiceSummary]{}, apperr.Forbidden("permission denied")
	}
	params := overviewdb.ListInvoicesParams{RowLimit: int64(req.Fetch())}
	if req.After != nil {
		params.AfterCreated = &req.After.CreatedAt
		params.AfterID = uuid.NullUUID{UUID: req.After.ID, Valid: true}
	}
	var rows []overviewdb.ListInvoicesRow
	err := s.tx.ReadTx(ctx, database.Tenant(p.TenantID), func(ctx context.Context) (err error) {
		rows, err = overviewdb.New(s.tx.Conn(ctx)).ListInvoices(ctx, params)
		return err
	})
	if err != nil {
		return paging.Page[InvoiceSummary]{}, err
	}
	items := make([]InvoiceSummary, len(rows))
	for i, r := range rows {
		items[i] = InvoiceSummary{ID: r.ID, OrderID: r.OrderID, Status: r.Status, TotalCents: r.TotalCents,
			Currency: r.Currency, Lines: r.LineCount, CreatedAt: r.CreatedAt}
	}
	return paging.NewPage(req, items, func(s InvoiceSummary) paging.Cursor {
		return paging.Cursor{CreatedAt: s.CreatedAt, ID: s.ID}
	}), nil
}
