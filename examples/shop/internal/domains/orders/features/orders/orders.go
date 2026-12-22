// Package orders is the orders domain's one feature.
package orders

import (
	"math"
	"time"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/apperr"
)

type Status string

const (
	Placed   Status = "placed"
	Invoiced Status = "invoiced"
)

type Line struct {
	SKU       string
	Quantity  int32
	UnitCents int64
}

type Order struct {
	TenantID   uuid.UUID
	ID         uuid.UUID
	CustomerID uuid.UUID
	Status     Status
	TotalCents int64
	InvoiceID  uuid.NullUUID
	Version    int64
	CreatedAt  time.Time
	Lines      []Line
}

// Currency is the shop's only currency for now.
const Currency = "USD"

// Place builds a new order from its lines.
func Place(tenant, customer uuid.UUID, lines []Line) (Order, error) {
	var violations []apperr.FieldViolation
	if customer == uuid.Nil {
		violations = append(violations, apperr.FieldViolation{Field: "customer_id", Description: "required"})
	}
	if len(lines) == 0 || len(lines) > 100 {
		violations = append(violations, apperr.FieldViolation{Field: "lines", Description: "between 1 and 100 lines"})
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
		return Order{}, apperr.Invalid("invalid order", violations...)
	}
	return Order{TenantID: tenant, ID: uuid.New(), CustomerID: customer, Status: Placed, TotalCents: total, Lines: lines}, nil
}
