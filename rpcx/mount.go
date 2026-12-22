package rpcx

import (
	"context"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/go-chi/chi/v5"
)

// MountOptions bounds what one call may cost (G2).
type MountOptions struct {
	MaxMessageBytes   int           // per message, both directions; required
	MaxStreamDuration time.Duration // streaming procedures; required, never past the token's expiry
}

// Mount serves server's procedures on r, next to the REST routes, on the
// same port (core §10.2): gRPC, gRPC-Web and the Connect protocol by content
// type, plus Connect over WebSocket for browser streams. Streaming calls get
// their deadline here, in HTTP middleware: a deadline set in an interceptor
// does not interrupt a blocked Send or Receive.
func Mount(r chi.Router, server *connect.Server, opts MountOptions) {
	if opts.MaxMessageBytes <= 0 || opts.MaxStreamDuration <= 0 {
		panic("rpcx.Mount: MaxMessageBytes and MaxStreamDuration are required")
	}
	streaming := map[string]bool{}
	services := map[string]bool{}
	for spec := range server.Specs() {
		streaming[spec.Procedure] = spec.StreamType != connect.StreamTypeUnary
		services[spec.Procedure[:strings.LastIndexByte(spec.Procedure, '/')+1]] = true
	}
	mux := http.NewServeMux()
	connecthttp.Mount(mux, server,
		connecthttp.WithReadMaxBytes(opts.MaxMessageBytes),
		connecthttp.WithSendMaxBytes(opts.MaxMessageBytes),
		connecthttp.WithWebSocket(),
		connecthttp.WithWebSocketAllowedHeaders("Authorization", "Idempotency-Key"),
	)
	bounded := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if streaming[req.URL.Path] {
			ctx, cancel := context.WithTimeout(req.Context(), opts.MaxStreamDuration)
			defer cancel()
			req = req.WithContext(ctx)
		}
		mux.ServeHTTP(w, req)
	})
	for prefix := range services {
		r.Handle(prefix+"*", bounded) // chi wildcard; the path is not stripped
	}
}

// CORSHeaders are the request and response headers browsers need for the
// Connect, gRPC-Web and platform protocols; pass them to httpx.CORS.
func CORSHeaders() (allow, expose []string) {
	allow = []string{
		"Connect-Protocol-Version", "Connect-Timeout-Ms", "Connect-Accept-Encoding", "Connect-Content-Encoding",
		"Grpc-Timeout", "X-Grpc-Web", "X-User-Agent", "Content-Encoding",
	}
	expose = []string{"Grpc-Status", "Grpc-Message", "Grpc-Status-Details-Bin", "Content-Encoding", "Connect-Content-Encoding"}
	return allow, expose
}

// draining is closed when the server starts shutting down (G5).
var draining = make(chan struct{})

// Draining is closed at shutdown, before the HTTP server's graceful stop.
// Stream handlers select on it and end with Unavailable ("server draining"),
// so clients reconnect to another replica.
func Draining() <-chan struct{} { return draining }

// StartDraining is called once by the HTTP runner when shutdown begins.
func StartDraining() { close(draining) }
