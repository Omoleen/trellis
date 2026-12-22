package httpapi

import (
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/httpx"
	"github.com/omoleen/trellis/paging"
)

func (h handlers) listInvoices(w http.ResponseWriter, r *http.Request) {
	req, err := paging.Parse(r.URL.Query().Get("limit"), r.URL.Query().Get("cursor"))
	if err != nil {
		httpx.WriteError(w, r, h.logger, err)
		return
	}
	p, _ := auth.PrincipalFromContext(r.Context()) // the route's policy required one
	page, err := h.f.Overview.Invoices(r.Context(), p, req)
	if err != nil {
		httpx.WriteError(w, r, h.logger, err)
		return
	}
	out := paging.Page[summaryDTO]{Items: make([]summaryDTO, len(page.Items)), NextCursor: page.NextCursor}
	for i, s := range page.Items {
		out.Items[i] = toSummary(s)
	}
	write(w, http.StatusOK, out)
}

func (h handlers) getInvoice(w http.ResponseWriter, r *http.Request) {
	id, ok := h.id(w, r)
	if !ok {
		return
	}
	p, _ := auth.PrincipalFromContext(r.Context())
	inv, err := h.f.Invoices.Get(r.Context(), p, id)
	if err != nil {
		httpx.WriteError(w, r, h.logger, err)
		return
	}
	write(w, http.StatusOK, toInvoice(inv))
}

func (h handlers) voidInvoice(w http.ResponseWriter, r *http.Request) {
	id, ok := h.id(w, r)
	if !ok {
		return
	}
	p, _ := auth.PrincipalFromContext(r.Context())
	inv, err := h.f.Invoices.Void(r.Context(), p, id)
	if err != nil {
		httpx.WriteError(w, r, h.logger, err)
		return
	}
	write(w, http.StatusOK, toInvoice(inv))
}

func (h handlers) id(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httpx.WriteError(w, r, h.logger, apperr.Invalid("invalid invoice id",
			apperr.FieldViolation{Field: "id", Description: "a UUID"}))
		return uuid.Nil, false
	}
	return id, true
}

func write(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body) // the status line is already sent; nothing left to report to
}
