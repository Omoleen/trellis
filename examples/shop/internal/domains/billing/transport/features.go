// Package transport holds what every way into billing may call.
package transport

import (
	"github.com/omoleen/trellis/database"

	"github.com/omoleen/trellis/examples/shop/internal/domains/billing/features/invoices"
	"github.com/omoleen/trellis/examples/shop/internal/domains/billing/features/overview"
)

// Features are billing's services, built once by module/.
type Features struct {
	Tx       *database.TxManager // billing_rw, for job handlers and subscriptions
	Invoices *invoices.Service
	Overview *overview.Selector
}
