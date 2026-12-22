// Package overview is billing's read feature: the invoice list. It owns no
// tables and writes nothing (L7).
package overview

import (
	"time"

	"github.com/google/uuid"
)

type InvoiceSummary struct {
	ID         uuid.UUID
	OrderID    uuid.UUID
	Status     string
	TotalCents int64
	Currency   string
	Lines      int32
	CreatedAt  time.Time
}
