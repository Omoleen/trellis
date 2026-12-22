//go:build integration

package idempotency_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/idempotency"
)

func handler(w world, runs *atomic.Int32, status int) http.Handler {
	h := http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		runs.Add(1)
		body, _ := io.ReadAll(r.Body) // the wrapper restored the body it read
		err := w.billing.WithinTx(r.Context(), database.Tenant(w.tenant), func(ctx context.Context) error {
			_, err := w.billing.Conn(ctx).Exec(ctx, `INSERT INTO billing.effects (tenant_id, key) VALUES ($1, $2)`, w.tenant, string(body))
			return err
		})
		if err != nil {
			rw.WriteHeader(500)
			return
		}
		rw.Header().Set("Content-Type", "application/json")
		rw.WriteHeader(status)
		_, _ = rw.Write([]byte(`{"created":"` + string(body) + `"}`))
	})
	return idempotency.HTTP(w.store, "billing.invoices.create", slog.New(slog.DiscardHandler))(h)
}

func (w world) post(h http.Handler, key, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "/v1/invoices", strings.NewReader(body))
	if key != "" {
		r.Header.Set(idempotency.Header, key)
	}
	r = r.WithContext(auth.WithPrincipal(r.Context(), w.who))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	return rec
}

func TestHTTPReplaysARepeatedRequest(t *testing.T) {
	t.Parallel()
	w := newWorld(t, time.Minute)
	var runs atomic.Int32
	h := handler(w, &runs, 201)
	send := func(body string) *httptest.ResponseRecorder { return w.post(h, "order-77", body) }
	first := send("inv")
	if first.Code != 201 || first.Header().Get(idempotency.ReplayHeader) != "" {
		t.Fatalf("first: %d %v", first.Code, first.Header())
	}
	again := send("inv")
	if again.Code != 201 || again.Header().Get(idempotency.ReplayHeader) != "true" || again.Body.String() != first.Body.String() {
		t.Fatalf("repeat: %d %v %s", again.Code, again.Header(), again.Body.String())
	}
	if runs.Load() != 1 || w.effects(t) != 1 {
		t.Fatalf("runs %d, effects %d", runs.Load(), w.effects(t))
	}
	if reused := send("different body"); reused.Code != 400 {
		t.Fatalf("a reused key with another body: %d, want 400", reused.Code)
	}
}

func TestHTTPWithoutAKeyOrForReadsDoesNothing(t *testing.T) {
	t.Parallel()
	w := newWorld(t, time.Minute)
	var runs atomic.Int32
	h := handler(w, &runs, 201)
	w.post(h, "", "a")
	w.post(h, "", "a")
	if runs.Load() != 2 {
		t.Fatalf("without a key, each request runs: %d", runs.Load())
	}
	get := httptest.NewRequest("GET", "/v1/invoices", nil)
	get.Header.Set(idempotency.Header, "k")
	h.ServeHTTP(httptest.NewRecorder(), get.WithContext(auth.WithPrincipal(get.Context(), w.who)))
	if runs.Load() != 3 {
		t.Fatal("a GET with a key did not pass straight through")
	}
}

func TestHTTPRefusesAnInvalidKey(t *testing.T) {
	t.Parallel()
	w := newWorld(t, time.Minute)
	var runs atomic.Int32
	if rec := w.post(handler(w, &runs, 201), strings.Repeat("k", 300), "a"); rec.Code != 400 || runs.Load() != 0 {
		t.Fatalf("a 300-character key: %d, runs %d", rec.Code, runs.Load())
	}
}

func TestHTTPDoesNotStoreServerErrors(t *testing.T) {
	t.Parallel()
	w := newWorld(t, time.Minute)
	var runs atomic.Int32
	h := handler(w, &runs, 503)
	if rec := w.post(h, "k1", "a"); rec.Code != 503 {
		t.Fatalf("got %d", rec.Code)
	}
	// The mutation committed, so the key is committed but has no response:
	// a retry is told to fetch the resource rather than running again.
	if rec := w.post(h, "k1", "a"); rec.Code != 409 || runs.Load() != 1 {
		t.Fatalf("retry after a 5xx that committed: %d, runs %d", rec.Code, runs.Load())
	}
}
