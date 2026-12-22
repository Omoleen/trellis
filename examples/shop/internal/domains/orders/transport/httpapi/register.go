// Package httpapi implements api/openapi/orders.yaml.
package httpapi

import (
	"log/slog"
	"net/http"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/httpx"
	"github.com/omoleen/trellis/idempotency"

	"github.com/omoleen/trellis/examples/shop/internal/domains/orders"
	"github.com/omoleen/trellis/examples/shop/internal/domains/orders/transport"
)

type handlers struct {
	f      transport.Features
	logger *slog.Logger
}

// Register lists every orders route, one line each (L12).
func Register(rt httpx.Router, f transport.Features, idem *idempotency.Store, logger *slog.Logger) {
	h := handlers{f: f, logger: logger}
	rt.Handle("POST", "/v1/orders", auth.Require(orders.PermOrdersWrite), idempotency.HTTP(idem, "orders.orders.place", logger)(http.HandlerFunc(h.placeOrder)))
	rt.Handle("GET", "/v1/orders/{id}", auth.Require(orders.PermOrdersRead), http.HandlerFunc(h.getOrder))
}
