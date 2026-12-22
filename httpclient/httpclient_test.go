package httpclient_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/omoleen/trellis/httpclient"
	"github.com/omoleen/trellis/observability"
)

var opts = httpclient.Options{MaxConnsPerHost: 4, MaxIdleConnsPerHost: 2, ResponseHeaderTimeout: time.Second, Timeout: 2 * time.Second}

func TestOptionsAreRequired(t *testing.T) {
	t.Parallel()
	for _, o := range []httpclient.Options{{}, {MaxConnsPerHost: 1, MaxIdleConnsPerHost: 1, ResponseHeaderTimeout: time.Second}} {
		if _, err := httpclient.Internal(o); err == nil {
			t.Errorf("Internal accepted %+v", o)
		}
		if _, err := httpclient.External(o, false); err == nil {
			t.Errorf("External accepted %+v", o)
		}
	}
}

func TestExternalRefusesNonPublicAddresses(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	c, err := httpclient.External(opts, true)
	if err != nil {
		t.Fatal(err)
	}
	// A loopback server stands in for an internal one an attacker points a webhook at.
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL, nil)
	res, err := c.Do(req)
	if err == nil {
		_ = res.Body.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "refusing non-public address") {
		t.Fatalf("got %v, want the dialer to refuse loopback", err)
	}
}

func TestExternalRefusesPlainHTTPOutsideLocal(t *testing.T) {
	t.Parallel()
	c, err := httpclient.External(opts, false)
	if err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://example.com/hook", nil)
	res, err := c.Do(req)
	if err == nil {
		_ = res.Body.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "not https") {
		t.Fatalf("got %v, want plain HTTP refused", err)
	}
}

func TestInternalPropagatesTraceAndRequestID(t *testing.T) {
	otel.SetTracerProvider(sdktrace.NewTracerProvider())
	otel.SetTextMapPropagator(propagation.TraceContext{})
	got := make(chan http.Header, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { got <- r.Header.Clone() }))
	defer srv.Close()
	c, err := httpclient.Internal(opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx, span := otel.Tracer("t").Start(context.Background(), "caller")
	defer span.End()
	ctx = observability.WithCorrelationID(ctx, "req-42")
	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL, nil)
	res, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	h := <-got
	if h.Get("X-Request-ID") != "req-42" || !strings.Contains(h.Get("Traceparent"), span.SpanContext().TraceID().String()) {
		t.Fatalf("headers = %v, want the request ID and the caller's trace", h)
	}
}
