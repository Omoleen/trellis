// Package invoices is billing's write feature: everything that can change
// an invoice. Its rules are methods on Invoice (L10): no I/O.
package invoices

import (
	"math"
	"regexp"
	"time"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/apperr"
)

type Status string

const (
	Open Status = "open"
	Void Status = "void"
)

type Line struct {
	SKU       string
	Quantity  int32
	UnitCents int64
}

type Invoice struct {
	TenantID   uuid.UUID
	ID         uuid.UUID
	OrderID    uuid.UUID
	Status     Status
	TotalCents int64
	Currency   string
	Version    int64
	CreatedAt  time.Time
	Lines      []Line
}

var currencyCode = regexp.MustCompile(`^[A-Z]{3}$`)

// ForOrder builds the invoice for an order's lines.
func ForOrder(tenant, orderID uuid.UUID, lines []Line, currency string) (Invoice, error) {
	var violations []apperr.FieldViolation
	if len(lines) == 0 {
		violations = append(violations, apperr.FieldViolation{Field: "lines", Description: "an invoice needs at least one line"})
	}
	if !currencyCode.MatchString(currency) {
		violations = append(violations, apperr.FieldViolation{Field: "currency", Description: "an ISO 4217 code, e.g. USD"})
	}
	var total int64
	for _, l := range lines {
		switch {
		case l.SKU == "":
			violations = append(violations, apperr.FieldViolation{Field: "lines.sku", Description: "required"})
		case l.Quantity <= 0:
			violations = append(violations, apperr.FieldViolation{Field: "lines.quantity", Description: "must be positive"})
		case l.UnitCents < 0:
			violations = append(violations, apperr.FieldViolation{Field: "lines.unit_cents", Description: "must not be negative"})
		case l.UnitCents > 0 && int64(l.Quantity) > (math.MaxInt64-total)/l.UnitCents:
			violations = append(violations, apperr.FieldViolation{Field: "lines", Description: "total is too large"})
		default:
			total += int64(l.Quantity) * l.UnitCents
		}
	}
	if len(violations) > 0 {
		return Invoice{}, apperr.Invalid("invalid invoice", violations...)
	}
	return Invoice{TenantID: tenant, ID: uuid.New(), OrderID: orderID, Status: Open, TotalCents: total, Currency: currency, Lines: lines}, nil
}

// Voided is the invoice after voiding. A void invoice stays void: voiding it
// again is a conflict that will not change on its own (not retried).
func (i Invoice) Voided() (Invoice, error) {
	if i.Status == Void {
		return Invoice{}, apperr.Conflict("invoice is already void")
	}
	i.Status = Void
	return i, nil
}
