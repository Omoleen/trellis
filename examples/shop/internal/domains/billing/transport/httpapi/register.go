// Package httpapi implements api/openapi/billing.yaml.
package httpapi

import (
	"log/slog"
	"net/http"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/httpx"
	"github.com/omoleen/trellis/idempotency"

	"github.com/omoleen/trellis/examples/shop/internal/domains/billing"
	"github.com/omoleen/trellis/examples/shop/internal/domains/billing/transport"
)

type handlers struct {
	f      transport.Features
	logger *slog.Logger
}

// Register lists every billing route, one line each (L12).
func Register(rt httpx.Router, f transport.Features, idem *idempotency.Store, logger *slog.Logger) {
	h := handlers{f: f, logger: logger}
	once := func(op string, fn http.HandlerFunc) http.Handler { return idempotency.HTTP(idem, op, logger)(fn) }
	rt.Handle("GET", "/v1/invoices", auth.Require(billing.PermInvoicesRead), http.HandlerFunc(h.listInvoices))
	rt.Handle("GET", "/v1/invoices/{id}", auth.Require(billing.PermInvoicesRead), http.HandlerFunc(h.getInvoice))
	rt.Handle("POST", "/v1/invoices/{id}/void", auth.Require(billing.PermInvoicesVoid), once("billing.invoices.void", h.voidInvoice))
}
