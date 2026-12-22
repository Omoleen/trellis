package httpx_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/httpx"
)

var ok = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })

func serve(h http.Handler, r *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	return rec
}

func withPrincipal(r *http.Request, perms ...string) *http.Request {
	set := map[string]struct{}{}
	for _, p := range perms {
		set[p] = struct{}{}
	}
	return r.WithContext(auth.WithPrincipal(r.Context(), auth.Principal{ActorID: uuid.New(), TenantID: uuid.New(), Permissions: set}))
}

func TestRouterRefusesRoutesWithoutAPolicy(t *testing.T) {
	t.Parallel()
	defer func() {
		if recover() == nil {
			t.Fatal("route without a policy was registered")
		}
	}()
	httpx.NewRouter(chi.NewRouter(), discard).Handle("GET", "/x", auth.Policy{}, ok)
}

func TestRouterEnforcesEachRoutesPolicy(t *testing.T) {
	t.Parallel()
	mux := chi.NewRouter()
	rt := httpx.NewRouter(mux, discard)
	rt.Handle("GET", "/public", auth.Public(), ok)
	rt.Route("/v1", func(rt httpx.Router) {
		rt.Handle("GET", "/invoices", auth.Require("billing.invoices.read"), ok)
	})
	cases := []struct {
		name string
		req  *http.Request
		want int
	}{
		{"public, anonymous", httptest.NewRequest("GET", "/public", nil), 204},
		{"protected, anonymous", httptest.NewRequest("GET", "/v1/invoices", nil), 401},
		{"protected, lacking permission", withPrincipal(httptest.NewRequest("GET", "/v1/invoices", nil), "orders.read"), 403},
		{"protected, permitted", withPrincipal(httptest.NewRequest("GET", "/v1/invoices", nil), "billing.invoices.read"), 204},
		{"wrong method", httptest.NewRequest("POST", "/public", nil), 405},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			if got := serve(mux, c.req).Code; got != c.want {
				t.Fatalf("status %d, want %d", got, c.want)
			}
		})
	}
}

// discard is the logger for tests that do not read logs. Tests never use
// slog.Default(): TestAuthenticate's observability.Init replaces it.
var discard = slog.New(slog.DiscardHandler)
