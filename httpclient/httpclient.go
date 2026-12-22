// Package httpclient builds the platform's outbound HTTP clients: one per
// destination class, with explicit limits (C1), never http.DefaultClient.
package httpclient

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/propagation"

	"github.com/omoleen/trellis/observability"
)

// Options are a destination class's limits. All are required.
type Options struct {
	MaxConnsPerHost       int
	MaxIdleConnsPerHost   int
	ResponseHeaderTimeout time.Duration
	Timeout               time.Duration // the whole request, body included
}

func (o Options) validate() error {
	if o.MaxConnsPerHost <= 0 || o.MaxIdleConnsPerHost <= 0 || o.ResponseHeaderTimeout <= 0 || o.Timeout <= 0 {
		return errors.New("httpclient: every Options limit is required (C1)")
	}
	return nil
}

func transport(o Options, dial func(ctx context.Context, network, addr string) (net.Conn, error)) *http.Transport {
	return &http.Transport{
		Proxy:                 nil, // never an environment proxy
		DialContext:           dial,
		MaxConnsPerHost:       o.MaxConnsPerHost,
		MaxIdleConnsPerHost:   o.MaxIdleConnsPerHost,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: o.ResponseHeaderTimeout,
		ForceAttemptHTTP2:     true,
	}
}

// Internal is for our own services (RPC, internal APIs). It propagates the
// trace context and the request ID.
func Internal(o Options) (*http.Client, error) {
	if err := o.validate(); err != nil {
		return nil, err
	}
	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	return &http.Client{
		Timeout:   o.Timeout,
		Transport: otelhttp.NewTransport(requestID{transport(o, dialer.DialContext)}),
	}, nil
}

// requestID forwards the correlation ID to our own services.
type requestID struct{ next http.RoundTripper }

func (t requestID) RoundTrip(r *http.Request) (*http.Response, error) {
	if id := observability.CorrelationID(r.Context()); id != "" && r.Header.Get("X-Request-ID") == "" {
		r = r.Clone(r.Context())
		r.Header.Set("X-Request-ID", id)
	}
	return t.next.RoundTrip(r)
}

// External is for third parties and webhooks (W3): an SSRF-safe dialer, no
// proxy, no redirects, HTTPS only (allowHTTP is for local runs), and nothing
// of ours propagated: trace and request IDs never leave our systems. Calls
// still get client spans.
func External(o Options, allowHTTP bool) (*http.Client, error) {
	return external(o, allowHTTP, SafeDialer().DialContext)
}

func external(o Options, allowHTTP bool, dial func(ctx context.Context, network, addr string) (net.Conn, error)) (*http.Client, error) {
	if err := o.validate(); err != nil {
		return nil, err
	}
	noPropagation := otelhttp.WithPropagators(propagation.NewCompositeTextMapPropagator())
	return &http.Client{
		Timeout:       o.Timeout,
		Transport:     otelhttp.NewTransport(httpsOnly{next: transport(o, dial), allowHTTP: allowHTTP}, noPropagation),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}

type httpsOnly struct {
	next      http.RoundTripper
	allowHTTP bool
}

func (t httpsOnly) RoundTrip(r *http.Request) (*http.Response, error) {
	allowed := r.URL.Scheme == "https" || (t.allowHTTP && r.URL.Scheme == "http")
	if !allowed {
		return nil, fmt.Errorf("httpclient: %s is not https", r.URL.Redacted())
	}
	return t.next.RoundTrip(r)
}
