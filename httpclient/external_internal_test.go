package httpclient

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/omoleen/trellis/observability"
)

// White-box (T15): the external client with a dialer that allows loopback,
// so its behaviour can be checked against a local server.

func TestExternalSendsNothingOfOursAndFollowsNoRedirects(t *testing.T) {
	otel.SetTracerProvider(sdktrace.NewTracerProvider())
	otel.SetTextMapPropagator(propagation.TraceContext{})
	got := make(chan http.Header, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r.Header.Clone()
		if r.URL.Path == "/hook" {
			http.Redirect(w, r, "/internal-admin", http.StatusFound)
		}
	}))
	defer srv.Close()
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1") // must be ignored
	c, err := external(Options{MaxConnsPerHost: 1, MaxIdleConnsPerHost: 1, ResponseHeaderTimeout: 1e9, Timeout: 2e9}, true, (&net.Dialer{}).DialContext)
	if err != nil {
		t.Fatal(err)
	}
	ctx, span := otel.Tracer("t").Start(context.Background(), "deliver")
	defer span.End()
	ctx = observability.WithCorrelationID(ctx, "req-7")
	req, _ := http.NewRequestWithContext(ctx, "POST", srv.URL+"/hook", nil)
	res, err := c.Do(req)
	if err != nil {
		t.Fatalf("request failed (an environment proxy was used?): %v", err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusFound {
		t.Fatalf("status %d: the redirect was followed", res.StatusCode)
	}
	h := <-got
	if h.Get("Traceparent") != "" || h.Get("X-Request-ID") != "" {
		t.Fatalf("our trace or request ID left our systems: %v", h)
	}
	select {
	case <-got:
		t.Fatal("the redirect target was requested")
	default:
	}
}
