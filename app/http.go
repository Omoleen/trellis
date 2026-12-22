package app

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"
)

// HTTPRunner serves REST, RPC and MCP on one port. It accepts HTTP/1.1 and
// unencrypted HTTP/2, for gRPC clients inside the cluster (TLS ends at the
// ingress).
type HTTPRunner struct {
	addr     string
	srv      *http.Server
	draining chan struct{}
	ready    chan struct{}
	mu       sync.Mutex
	bound    net.Addr
}

func NewHTTPRunner(addr string, h http.Handler) *HTTPRunner {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	r := &HTTPRunner{addr: addr, draining: make(chan struct{}), ready: make(chan struct{}), srv: &http.Server{
		Handler:           h,
		Protocols:         protocols,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      90 * time.Second, // above the longest request/tool timeout; SSE extends it per write
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}}
	// Shutdown waits for idle connections; long-lived streams must be told to end.
	r.srv.RegisterOnShutdown(func() { close(r.draining) })
	return r
}

// Draining is closed when shutdown starts. SSE streams and RPC streams
// (rpcx.MountOptions.Draining) end on it.
func (r *HTTPRunner) Draining() <-chan struct{} { return r.draining }

// Addr is the address the server listens on, once it does (":0" picks a port).
func (r *HTTPRunner) Addr() net.Addr {
	<-r.ready
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.bound
}

func (r *HTTPRunner) Name() string { return "http" }

func (r *HTTPRunner) Start() error {
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", r.addr)
	if err != nil {
		close(r.ready)
		return err
	}
	r.mu.Lock()
	r.bound = ln.Addr()
	r.mu.Unlock()
	close(r.ready)
	if err := r.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (r *HTTPRunner) Stop(ctx context.Context) error {
	if err := r.srv.Shutdown(ctx); err != nil {
		return errors.Join(err, r.srv.Close()) // drain timed out: drop remaining connections
	}
	return nil
}
