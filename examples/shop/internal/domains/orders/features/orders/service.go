package orders

import (
	"context"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/events"

	"github.com/omoleen/trellis/examples/shop/internal/domains/orders"
)

type Service struct {
	tx      *database.TxManager
	repo    *Repository
	events  *events.Bus
	billing Billing
}

func NewService(tx *database.TxManager, repo *Repository, bus *events.Bus, billing Billing) *Service {
	return &Service{tx: tx, repo: repo, events: bus, billing: billing}
}

func require(p auth.Principal, perm string) error {
	if !p.HasPermission(perm) {
		return apperr.Forbidden("permission denied")
	}
	return nil
}

// Place records the order and publishes it; billing invoices it from the
// event, so no transaction spans both domains (L11).
func (s *Service) Place(ctx context.Context, p auth.Principal, customer uuid.UUID, lines []Line) (Order, error) {
	if err := require(p, orders.PermOrdersWrite); err != nil {
		return Order{}, err
	}
	draft, err := Place(p.TenantID, customer, lines)
	if err != nil {
		return Order{}, err
	}
	var out Order
	err = s.tx.WithinTx(ctx, database.Tenant(p.TenantID), func(ctx context.Context) error {
		created, err := s.repo.Create(ctx, draft)
		if err != nil {
			return err
		}
		out = created
		ev := orders.OrderPlacedV1{OrderID: created.ID, CustomerID: created.CustomerID, TotalCents: created.TotalCents, Currency: Currency}
		for _, l := range created.Lines {
			ev.Lines = append(ev.Lines, orders.OrderLineV1{SKU: l.SKU, Quantity: l.Quantity, UnitCents: l.UnitCents})
		}
		return events.Publish(ctx, s.events, p, created.ID, created.Version, ev)
	})
	return out, err
}

// OrderView is an order with what billing knows about it.
type OrderView struct {
	Order
	Invoice *InvoiceSummary
}

// Get returns the order and, through the billing port, its invoice. The
// port is called after the order's transaction has ended (L11).
func (s *Service) Get(ctx context.Context, p auth.Principal, id uuid.UUID) (OrderView, error) {
	if err := require(p, orders.PermOrdersRead); err != nil {
		return OrderView{}, err
	}
	var o Order
	err := s.tx.ReadTx(ctx, database.Tenant(p.TenantID), func(ctx context.Context) (err error) {
		o, err = s.repo.Get(ctx, id)
		return err
	})
	if err != nil {
		return OrderView{}, err
	}
	view := OrderView{Order: o}
	if o.InvoiceID.Valid {
		inv, found, err := s.billing.InvoiceFor(ctx, p, o.ID)
		if err != nil {
			return OrderView{}, err
		}
		if found {
			view.Invoice = &inv
		}
	}
	return view, nil
}

// MarkInvoiced records billing's invoice for the order (from its event).
func (s *Service) MarkInvoiced(ctx context.Context, p auth.Principal, orderID, invoiceID uuid.UUID) error {
	if err := require(p, orders.PermOrdersWrite); err != nil {
		return err
	}
	return s.tx.WithinTx(ctx, database.Tenant(p.TenantID), func(ctx context.Context) error {
		_, err := s.repo.MarkInvoiced(ctx, orderID, invoiceID)
		return err
	})
}
