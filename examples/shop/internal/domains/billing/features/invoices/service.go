package invoices

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/events"
	"github.com/omoleen/trellis/jobs"

	"github.com/omoleen/trellis/examples/shop/internal/domains/billing"
)

// Mailer sends invoices to customers: an external provider, so an
// interface (GD7). The app wires a real one; tests use a fake.
type Mailer interface {
	SendInvoice(ctx context.Context, idempotencyKey string, i Invoice) error
}

type Service struct {
	tx     *database.TxManager
	repo   *Repository
	jobs   *jobs.Queue
	events *events.Bus
	mailer Mailer
}

func NewService(tx *database.TxManager, repo *Repository, q *jobs.Queue, bus *events.Bus, mailer Mailer) *Service {
	return &Service{tx: tx, repo: repo, jobs: q, events: bus, mailer: mailer}
}

func require(p auth.Principal, perm string) error {
	if !p.HasPermission(perm) {
		return apperr.Forbidden("permission denied")
	}
	return nil
}

// CreateForOrder invoices an order. It is safe to call twice for one order:
// the second call returns the first invoice.
func (s *Service) CreateForOrder(ctx context.Context, p auth.Principal, orderID uuid.UUID, lines []Line, currency string) (Invoice, error) {
	if err := require(p, billing.PermInvoicesWrite); err != nil {
		return Invoice{}, err
	}
	draft, err := ForOrder(p.TenantID, orderID, lines, currency)
	if err != nil {
		return Invoice{}, err
	}
	var out Invoice
	err = s.tx.WithinTx(ctx, database.Tenant(p.TenantID), func(ctx context.Context) error {
		created, ok, err := s.repo.Create(ctx, draft)
		if err != nil {
			return err
		}
		if !ok { // already invoiced: return that invoice, enqueue and publish nothing again
			out, err = s.repo.ByOrder(ctx, orderID)
			return err
		}
		out = created
		// The email and the event commit with the invoice, or not at all (J1, J7).
		email := SendInvoiceEmail{InvoiceID: created.ID, TotalCents: created.TotalCents, Currency: created.Currency}
		if err := jobs.Enqueue(ctx, s.jobs, p, email, jobs.EnqueueOptions{MaxAttempts: 16}); err != nil {
			return err
		}
		return events.Publish(ctx, s.events, p, created.ID, created.Version, billing.InvoiceCreatedV1{
			InvoiceID: created.ID, OrderID: orderID, TotalCents: created.TotalCents, Currency: created.Currency,
		})
	})
	return out, err
}

func (s *Service) Get(ctx context.Context, p auth.Principal, id uuid.UUID) (Invoice, error) {
	if err := require(p, billing.PermInvoicesRead); err != nil {
		return Invoice{}, err
	}
	var out Invoice
	err := s.tx.ReadTx(ctx, database.Tenant(p.TenantID), func(ctx context.Context) (err error) {
		out, err = s.repo.Get(ctx, id)
		return err
	})
	return out, err
}

// ForOrder is the invoice of an order: what other domains read through
// their ports.
func (s *Service) ForOrder(ctx context.Context, p auth.Principal, orderID uuid.UUID) (Invoice, error) {
	if err := require(p, billing.PermInvoicesRead); err != nil {
		return Invoice{}, err
	}
	var out Invoice
	err := s.tx.ReadTx(ctx, database.Tenant(p.TenantID), func(ctx context.Context) (err error) {
		out, err = s.repo.ByOrder(ctx, orderID)
		return err
	})
	return out, err
}

func (s *Service) Void(ctx context.Context, p auth.Principal, id uuid.UUID) (Invoice, error) {
	if err := require(p, billing.PermInvoicesVoid); err != nil {
		return Invoice{}, err
	}
	var out Invoice
	err := s.tx.WithinTx(ctx, database.Tenant(p.TenantID), func(ctx context.Context) error {
		current, err := s.repo.GetForUpdate(ctx, id)
		if err != nil {
			return err
		}
		voided, err := current.Voided()
		if err != nil {
			return err
		}
		saved, err := s.repo.Void(ctx, voided)
		if err != nil {
			return err
		}
		out = saved
		// The version is the one the update returned (D6).
		return events.Publish(ctx, s.events, p, saved.ID, saved.Version,
			billing.InvoiceVoidedV1{InvoiceID: saved.ID, OrderID: saved.OrderID})
	})
	return out, err
}

// SendInvoiceEmail runs the external job: no transaction is open (J3). The
// job carries what the email shows; only the status, which can change, is
// read again (J11).
func (s *Service) SendInvoiceEmail(ctx context.Context, p auth.Principal, job SendInvoiceEmail, idempotencyKey string) error {
	if err := require(p, billing.PermInvoicesRead); err != nil {
		return err
	}
	var status Status
	err := s.tx.ReadTx(ctx, database.Tenant(p.TenantID), func(ctx context.Context) (err error) {
		status, err = s.repo.Status(ctx, job.InvoiceID)
		return err
	})
	if err != nil {
		return err
	}
	if status == Void {
		return nil // voided before the email went out
	}
	inv := Invoice{TenantID: p.TenantID, ID: job.InvoiceID, TotalCents: job.TotalCents, Currency: job.Currency, Status: status}
	id := job.InvoiceID
	if err := s.mailer.SendInvoice(ctx, idempotencyKey, inv); err != nil {
		return apperr.Unavailable("mail provider unavailable", fmt.Errorf("send invoice %s: %w", id, err))
	}
	return nil
}
