package httpapi

import (
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/httpx"

	"github.com/omoleen/trellis/examples/shop/internal/domains/orders/features/orders"
)

const maxBody = 64 << 10

func (h handlers) placeOrder(w http.ResponseWriter, r *http.Request) {
	var req placeOrderRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		httpx.WriteError(w, r, h.logger, apperr.Invalid("invalid request body: "+err.Error()))
		return
	}
	lines := make([]orders.Line, len(req.Lines))
	for i, l := range req.Lines {
		lines[i] = orders.Line{SKU: l.SKU, Quantity: l.Quantity, UnitCents: l.UnitCents}
	}
	p, _ := auth.PrincipalFromContext(r.Context()) // the route's policy required one
	o, err := h.f.Orders.Place(r.Context(), p, req.CustomerID, lines)
	if err != nil {
		httpx.WriteError(w, r, h.logger, err)
		return
	}
	w.Header().Set("Location", "/v1/orders/"+o.ID.String())
	write(w, http.StatusCreated, toOrder(o, nil))
}

func (h handlers) getOrder(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httpx.WriteError(w, r, h.logger, apperr.Invalid("invalid order id", apperr.FieldViolation{Field: "id", Description: "a UUID"}))
		return
	}
	p, _ := auth.PrincipalFromContext(r.Context())
	view, err := h.f.Orders.Get(r.Context(), p, id)
	if err != nil {
		httpx.WriteError(w, r, h.logger, err)
		return
	}
	write(w, http.StatusOK, toOrder(view.Order, view.Invoice))
}

func write(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body) // the status line is already sent; nothing left to report to
}
