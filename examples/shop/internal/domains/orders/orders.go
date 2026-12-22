// Package orders holds what the orders domain's features share, and the
// events it publishes.
package orders

import "github.com/google/uuid"

type OrderLineV1 struct {
	SKU       string `json:"sku"`
	Quantity  int32  `json:"quantity"`
	UnitCents int64  `json:"unit_cents"`
}

// OrderPlacedV1 is published when a customer places an order.
type OrderPlacedV1 struct {
	OrderID    uuid.UUID     `json:"order_id"`
	CustomerID uuid.UUID     `json:"customer_id"`
	Lines      []OrderLineV1 `json:"lines"`
	TotalCents int64         `json:"total_cents"`
	Currency   string        `json:"currency"`
}

func (OrderPlacedV1) EventType() string  { return "orders.order.placed" }
func (OrderPlacedV1) SchemaVersion() int { return 1 }

const (
	PermOrdersRead  = "orders.orders.read"
	PermOrdersWrite = "orders.orders.write"
)
