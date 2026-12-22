// Package transport holds what every way into orders may call.
package transport

import (
	"github.com/omoleen/trellis/database"

	"github.com/omoleen/trellis/examples/shop/internal/domains/orders/features/orders"
)

type Features struct {
	Tx     *database.TxManager // orders_rw
	Orders *orders.Service
}
