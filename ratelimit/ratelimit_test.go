package ratelimit_test

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/ratelimit"
	"github.com/omoleen/trellis/ratelimit/memory"
	"github.com/omoleen/trellis/timeutil"
)

var proxies = []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}

func request(remote, xff string) *http.Request {
	r := httptest.NewRequest("GET", "/v1/invoices", nil)
	r.RemoteAddr = remote
	if xff != "" {
		r.Header.Set("X-Forwarded-For", xff)
	}
	return r
}

func TestClientIP(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, remote, xff, want string
	}{
		{"direct, no proxy", "203.0.113.9:5000", "", "203.0.113.9"},
		{"an untrusted peer cannot claim an address", "203.0.113.9:5000", "198.51.100.1", "203.0.113.9"},
		{"through our proxy", "10.0.0.5:5000", "198.51.100.1", "198.51.100.1"},
		{"a spoofed first hop is ignored", "10.0.0.5:5000", "1.2.3.4, 198.51.100.1", "198.51.100.1"},
		{"through two of our proxies", "10.0.0.5:5000", "198.51.100.1, 10.0.0.7", "198.51.100.1"},
		{"a malformed header falls back to the peer", "10.0.0.5:5000", "nonsense", "10.0.0.5"},
	}
	for _, c := range cases {
		if got := ratelimit.ClientIP(request(c.remote, c.xff), proxies); got != c.want {
			t.Errorf("%s: ClientIP = %s, want %s", c.name, got, c.want)
		}
	}
}

func TestKeys(t *testing.T) {
	t.Parallel()
	a := &auth.Principal{ActorID: uuid.New(), TenantID: uuid.New()}
	b := &auth.Principal{ActorID: a.ActorID, TenantID: uuid.New()}
	if ratelimit.Key(a, "write", "") == ratelimit.Key(b, "write", "") {
		t.Fatal("two tenants share a bucket")
	}
	if ratelimit.Key(a, "write", "") == ratelimit.Key(a, "read", "") {
		t.Fatal("two classes share a bucket")
	}
	cli := *a
	cli.ClientID = "mobile"
	if ratelimit.Key(&cli, "write", "") == ratelimit.Key(a, "write", "") {
		t.Fatal("a client's bucket is the actor's")
	}
	if ratelimit.Key(nil, "login", "198.51.100.1") == ratelimit.Key(nil, "login", "198.51.100.2") {
		t.Fatal("anonymous callers from two addresses share a bucket")
	}
}

type failing struct{}

func (failing) Allow(context.Context, string, ratelimit.Rule, int) (ratelimit.Decision, error) {
	return ratelimit.Decision{}, errors.New("redis down")
}

func classify(r *http.Request) (string, ratelimit.Rule, bool) {
	if r.URL.Path == "/healthz" {
		return "", ratelimit.Rule{}, false
	}
	return "api", ratelimit.Rule{Rate: 1, Burst: 2}, true
}

func TestHTTPMiddleware(t *testing.T) {
	t.Parallel()
	l := memory.New(100, func() int { return 1 }, timeutil.NewManual(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)))
	h := ratelimit.HTTP(l, classify, proxies, slog.New(slog.DiscardHandler))(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	serve := func(r *http.Request) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		return rec
	}

	first := serve(request("203.0.113.9:1", ""))
	if first.Code != 200 || first.Header().Get("RateLimit-Limit") != "2" || first.Header().Get("RateLimit-Remaining") != "1" {
		t.Fatalf("first: %d %v", first.Code, first.Header())
	}
	serve(request("203.0.113.9:1", ""))
	denied := serve(request("203.0.113.9:1", ""))
	if denied.Code != 429 || denied.Header().Get("Retry-After") != "1" || denied.Header().Get("RateLimit-Remaining") != "0" {
		t.Fatalf("third: %d %v", denied.Code, denied.Header())
	}
	if rec := serve(request("203.0.113.10:1", "")); rec.Code != 200 {
		t.Fatal("another address was limited")
	}
	for range 5 {
		if rec := serve(httptest.NewRequest("GET", "/healthz", nil)); rec.Code != 200 || rec.Header().Get("RateLimit-Limit") != "" {
			t.Fatal("an exempt route was limited")
		}
	}
}

func TestHTTPFailsOpenWhenTheLimiterFails(t *testing.T) {
	t.Parallel()
	reached := false
	h := ratelimit.HTTP(failing{}, classify, nil, slog.New(slog.DiscardHandler))(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { reached = true }))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, request("203.0.113.9:1", ""))
	if !reached || rec.Code != 200 {
		t.Fatalf("a limiter failure blocked the request: %d", rec.Code)
	}
}
