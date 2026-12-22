package httpx_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/httpx"
	"github.com/omoleen/trellis/observability"
)

type fakeVerifier struct {
	p   auth.Principal
	got string
}

func (f *fakeVerifier) Verify(_ context.Context, raw string) (auth.Principal, error) {
	f.got = raw
	if raw != "good" {
		return auth.Principal{}, auth.ErrInvalidToken
	}
	return f.p, nil
}

func TestAuthenticate(t *testing.T) {
	t.Parallel()
	p := auth.Principal{ActorID: uuid.New(), TenantID: uuid.New()}
	var seen *auth.Principal
	var logs bytes.Buffer
	log := slog.New(observabilityHandler(&logs))
	h := httpx.Authenticate(&fakeVerifier{p: p}, discard)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = nil
		if got, ok := auth.PrincipalFromContext(r.Context()); ok {
			seen = &got
		}
		log.InfoContext(r.Context(), "handled")
	}))

	t.Run("no header: no principal, the policy decides", func(t *testing.T) {
		rec := serve(h, httptest.NewRequest("GET", "/", nil))
		if rec.Code != 200 || seen != nil {
			t.Fatalf("status %d, principal %v", rec.Code, seen)
		}
	})
	for _, header := range []string{"Bearer bad", "Basic Z29vZA==", "Bearer", "Bearer ", "good"} {
		t.Run("rejected: "+header, func(t *testing.T) {
			r := httptest.NewRequest("GET", "/", nil)
			r.Header.Set("Authorization", header)
			rec := serve(h, r)
			if rec.Code != 401 || rec.Header().Get("WWW-Authenticate") != `Bearer error="invalid_token"` {
				t.Fatalf("status %d, challenge %q", rec.Code, rec.Header().Get("WWW-Authenticate"))
			}
		})
	}
	t.Run("valid, any case of the scheme", func(t *testing.T) {
		logs.Reset()
		r := httptest.NewRequest("GET", "/", nil)
		r.Header.Set("Authorization", "bearer good")
		if rec := serve(h, r); rec.Code != 200 || seen == nil || seen.ActorID != p.ActorID {
			t.Fatalf("status %d, principal %v", rec.Code, seen)
		}
		if !strings.Contains(logs.String(), p.TenantID.String()) || !strings.Contains(logs.String(), p.ActorID.String()) {
			t.Fatalf("log line lacks tenant and actor: %s", logs.String())
		}
	})
}

// observabilityHandler is the production log handler writing to buf.
func observabilityHandler(buf *bytes.Buffer) slog.Handler {
	prov, err := observability.Init(context.Background(), observability.Config{ServiceName: "t", Output: buf})
	if err != nil {
		panic(err)
	}
	return prov.Logger.Handler()
}

func TestRecover(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	h := httpx.Recover(slog.New(slog.NewJSONHandler(&logs, nil)))(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("nil map write")
	}))
	rec := serve(h, httptest.NewRequest("GET", "/", nil))
	if rec.Code != 500 || strings.Contains(rec.Body.String(), "nil map") {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(logs.String(), "nil map write") {
		t.Fatalf("panic not logged: %s", logs.String())
	}
}

func TestRecoverLetsAbortHandlerThrough(t *testing.T) {
	t.Parallel()
	h := httpx.Recover(discard)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(http.ErrAbortHandler)
	}))
	defer func() {
		if v := recover(); v == nil || !errors.Is(v.(error), http.ErrAbortHandler) {
			t.Fatalf("recovered %v, want http.ErrAbortHandler re-panicked", v)
		}
	}()
	serve(h, httptest.NewRequest("GET", "/", nil))
}

func TestRequestID(t *testing.T) {
	t.Parallel()
	var got string
	inner := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { got = observability.CorrelationID(r.Context()) })
	trusted := httpx.RequestID(func(*http.Request) bool { return true })(inner)
	untrusted := httpx.RequestID(func(*http.Request) bool { return false })(inner)

	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("X-Request-ID", "abc-123")
	if rec := serve(trusted, r); got != "abc-123" || rec.Header().Get("X-Request-ID") != "abc-123" {
		t.Fatalf("trusted caller's ID not kept: ctx %q, header %q", got, rec.Header().Get("X-Request-ID"))
	}
	for name, h := range map[string]http.Handler{"untrusted": untrusted, "trusted with an invalid ID": trusted} {
		r := httptest.NewRequest("GET", "/", nil)
		if name == "untrusted" {
			r.Header.Set("X-Request-ID", "abc-123")
		} else {
			r.Header.Set("X-Request-ID", "has spaces\nand newline")
		}
		rec := serve(h, r)
		if _, err := uuid.Parse(got); err != nil || rec.Header().Get("X-Request-ID") != got {
			t.Fatalf("%s: want a fresh UUID, got ctx %q header %q", name, got, rec.Header().Get("X-Request-ID"))
		}
	}
}

func TestAccessLog(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	mux := chi.NewRouter()
	mux.Use(httpx.AccessLog(slog.New(slog.NewJSONHandler(&logs, nil))))
	mux.Get("/v1/invoices/{id}", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("hello")) })
	mux.Get("/boom", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(502) })

	serve(mux, httptest.NewRequest("GET", "/v1/invoices/7f0c", nil))
	var line map[string]any
	if err := json.Unmarshal(logs.Bytes(), &line); err != nil {
		t.Fatal(err)
	}
	if line["route"] != "/v1/invoices/{id}" || line["status"] != float64(200) || line["bytes"] != float64(5) ||
		line["level"] != "INFO" || line["method"] != "GET" {
		t.Fatalf("access line = %v", line)
	}
	if strings.Contains(logs.String(), "7f0c") {
		t.Fatal("raw path (with an ID) was logged")
	}
	logs.Reset()
	serve(mux, httptest.NewRequest("GET", "/boom", nil))
	if !strings.Contains(logs.String(), `"level":"ERROR"`) || !strings.Contains(logs.String(), `"status":502`) {
		t.Fatalf("5xx not logged as an error: %s", logs.String())
	}
}

func TestHealth(t *testing.T) {
	t.Parallel()
	if rec := serve(http.HandlerFunc(httpx.Healthz), httptest.NewRequest("GET", "/healthz", nil)); rec.Code != 200 || !strings.Contains(rec.Body.String(), "ok") {
		t.Fatalf("healthz: %d %s", rec.Code, rec.Body.String())
	}
	up := httpx.ReadinessCheck{Name: "db", Ping: func(context.Context) error { return nil }}
	down := httpx.ReadinessCheck{Name: "queue", Ping: func(context.Context) error { return errors.New("refused") }}
	if rec := serve(httpx.Readyz(discard, time.Second, up), httptest.NewRequest("GET", "/readyz", nil)); rec.Code != 200 {
		t.Fatalf("ready: %d", rec.Code)
	}
	var logs bytes.Buffer
	rec := serve(httpx.Readyz(slog.New(slog.NewJSONHandler(&logs, nil)), time.Second, up, down), httptest.NewRequest("GET", "/readyz", nil))
	if rec.Code != 503 || !strings.Contains(logs.String(), "queue") {
		t.Fatalf("not ready: %d, log %s", rec.Code, logs.String())
	}
	slow := httpx.ReadinessCheck{Name: "slow", Ping: func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }}
	start := time.Now()
	if rec := serve(httpx.Readyz(discard, 50*time.Millisecond, slow), httptest.NewRequest("GET", "/readyz", nil)); rec.Code != 503 || time.Since(start) > time.Second {
		t.Fatalf("a hanging check must time out: %d after %s", rec.Code, time.Since(start))
	}
}

func TestConsistencyTokenRoundTrip(t *testing.T) {
	t.Parallel()
	h := httpx.Consistency(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set(httpx.ConsistencyHeader, "16/B374D848")
	rec := serve(h, r)
	if rec.Header().Get(httpx.ConsistencyHeader) != "16/B374D848" {
		t.Fatalf("token not returned: %v", rec.Header())
	}
	cookie := rec.Result().Cookies()
	if len(cookie) != 1 || cookie[0].Name != "cst" || !cookie[0].HttpOnly || !cookie[0].Secure || cookie[0].SameSite != http.SameSiteLaxMode {
		t.Fatalf("cookie = %+v", cookie)
	}
	// A browser sends only the cookie.
	r = httptest.NewRequest("GET", "/", nil)
	r.AddCookie(&http.Cookie{Name: "cst", Value: "16/B374D848"})
	if rec := serve(h, r); rec.Header().Get(httpx.ConsistencyHeader) != "16/B374D848" {
		t.Fatal("cookie token not used")
	}
	// Anything that is not an LSN is ignored.
	r = httptest.NewRequest("GET", "/", nil)
	r.Header.Set(httpx.ConsistencyHeader, "'; DROP TABLE x; --")
	if rec := serve(h, r); rec.Header().Get(httpx.ConsistencyHeader) != "" || len(rec.Result().Cookies()) != 0 {
		t.Fatal("an invalid token was echoed")
	}
}
