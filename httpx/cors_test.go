package httpx_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/omoleen/trellis/httpx"
)

func TestCORS(t *testing.T) {
	t.Parallel()
	var reached int
	h := httpx.CORS(httpx.CORSConfig{
		Origins:       []string{"https://app.example.com"},
		AllowHeaders:  []string{"Connect-Protocol-Version"},
		ExposeHeaders: []string{"Grpc-Status"},
	})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { reached++; w.WriteHeader(200) }))

	preflight := func(origin string) *httptest.ResponseRecorder {
		r := httptest.NewRequestWithContext(t.Context(), "OPTIONS", "/v1/invoices", nil)
		r.Header.Set("Origin", origin)
		r.Header.Set("Access-Control-Request-Method", "POST")
		r.Header.Set("Access-Control-Request-Headers", "authorization, connect-protocol-version")
		return serve(h, r)
	}

	t.Run("allowed preflight", func(t *testing.T) {
		before := reached
		rec := preflight("https://app.example.com")
		hd := rec.Header()
		if rec.Code != 204 || hd.Get("Access-Control-Allow-Origin") != "https://app.example.com" ||
			hd.Get("Access-Control-Allow-Credentials") != "true" || hd.Get("Access-Control-Max-Age") != "7200" {
			t.Fatalf("%d %v", rec.Code, hd)
		}
		for _, want := range []string{"Authorization", "X-Consistency-Token", "Idempotency-Key", "Connect-Protocol-Version"} {
			if !strings.Contains(hd.Get("Access-Control-Allow-Headers"), want) {
				t.Errorf("Allow-Headers lacks %s: %q", want, hd.Get("Access-Control-Allow-Headers"))
			}
		}
		if reached != before {
			t.Error("a preflight reached the handler")
		}
	})
	t.Run("refused preflight", func(t *testing.T) {
		rec := preflight("https://evil.example.com")
		if rec.Header().Get("Access-Control-Allow-Origin") != "" || rec.Header().Get("Access-Control-Allow-Headers") != "" {
			t.Fatalf("CORS headers for a foreign origin: %v", rec.Header())
		}
	})
	t.Run("allowed request exposes platform headers", func(t *testing.T) {
		r := httptest.NewRequestWithContext(t.Context(), "POST", "/v1/invoices", nil)
		r.Header.Set("Origin", "https://app.example.com")
		rec := serve(h, r)
		exp := rec.Header().Get("Access-Control-Expose-Headers")
		for _, want := range []string{"X-Consistency-Token", "X-Request-ID", "Grpc-Status"} {
			if !strings.Contains(exp, want) {
				t.Errorf("Expose-Headers lacks %s: %q", want, exp)
			}
		}
		if rec.Header().Get("Vary") != "Origin" {
			t.Errorf("Vary = %q", rec.Header().Get("Vary"))
		}
	})
	t.Run("foreign request gets no CORS headers", func(t *testing.T) {
		r := httptest.NewRequestWithContext(t.Context(), "POST", "/v1/invoices", nil)
		r.Header.Set("Origin", "https://evil.example.com")
		if rec := serve(h, r); rec.Header().Get("Access-Control-Allow-Origin") != "" {
			t.Fatal("foreign origin allowed")
		}
	})
	t.Run("no Origin: untouched", func(t *testing.T) {
		rec := serve(h, httptest.NewRequestWithContext(t.Context(), "GET", "/v1/invoices", nil))
		if rec.Code != 200 || rec.Header().Get("Vary") != "" {
			t.Fatalf("%d %v", rec.Code, rec.Header())
		}
	})
}

func TestCORSRefusesWildcard(t *testing.T) {
	t.Parallel()
	defer func() {
		if recover() == nil {
			t.Fatal("wildcard origin accepted")
		}
	}()
	httpx.CORS(httpx.CORSConfig{Origins: []string{"*"}})
}
