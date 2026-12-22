package app_test

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/omoleen/trellis/app"
)

func TestHTTPRunnerServesHTTP1AndUnencryptedHTTP2(t *testing.T) {
	t.Parallel()
	r := app.NewHTTPRunner("127.0.0.1:0", http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = w.Write([]byte(req.Proto))
	}))
	done := make(chan error, 1)
	go func() { done <- r.Start() }()
	url := "http://" + r.Addr().String() + "/"
	h1 := get(t, http.DefaultClient, url)
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true) // h2c with prior knowledge, as gRPC clients use it
	h2c := &http.Client{Transport: &http.Transport{Protocols: protocols}}
	h2 := get(t, h2c, url)
	if h1 != "HTTP/1.1" || h2 != "HTTP/2.0" {
		t.Fatalf("protocols served: %q and %q, want HTTP/1.1 and HTTP/2.0 (gRPC clients use h2c)", h1, h2)
	}
	// The HTTP/2 server sends GOAWAY to the idle client connection and closes
	// it after about a second.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestHTTPRunnerSignalsDrainingWhenShutdownStarts(t *testing.T) {
	t.Parallel()
	r := app.NewHTTPRunner("127.0.0.1:0", http.NotFoundHandler())
	go func() { _ = r.Start() }()
	r.Addr()
	select {
	case <-r.Draining():
		t.Fatal("draining before shutdown")
	default:
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = r.Stop(ctx)
	select {
	case <-r.Draining():
	case <-time.After(time.Second):
		t.Fatal("Draining not closed by Stop")
	}
}

func TestHTTPRunnerReportsABindFailure(t *testing.T) {
	t.Parallel()
	taken, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = taken.Close() })
	if err := app.NewHTTPRunner(taken.Addr().String(), http.NotFoundHandler()).Start(); err == nil {
		t.Fatal("started on a port already in use")
	}
}

func get(t *testing.T, c *http.Client, url string) string {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	buf := make([]byte, 16)
	n, _ := res.Body.Read(buf)
	return string(buf[:n])
}
