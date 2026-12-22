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
	MaxMessageBytes   int             // per message, both directions; required
	MaxStreamDuration time.Duration   // streaming procedures; required, never past the token's expiry
	Draining          <-chan struct{} // closed when shutdown starts (app.HTTPRunner.Draining); required
}

// Mount serves server's procedures on r, next to the REST routes, on the
// same port (core §10.2): gRPC, gRPC-Web and the Connect protocol by content
// type, plus Connect over WebSocket for browser streams. Streaming calls get
// their deadline here, in HTTP middleware: a deadline set in an interceptor
// does not interrupt a blocked Send or Receive.
func Mount(r chi.Router, server *connect.Server, opts MountOptions) {
	if opts.MaxMessageBytes <= 0 || opts.MaxStreamDuration <= 0 || opts.Draining == nil {
		panic("rpcx.Mount: MaxMessageBytes, MaxStreamDuration and Draining are required")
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
		ctx := context.WithValue(req.Context(), drainingKey{}, opts.Draining)
		if streaming[req.URL.Path] {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, opts.MaxStreamDuration)
			defer cancel()
		}
		mux.ServeHTTP(w, req.WithContext(ctx))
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

type drainingKey struct{}

// Draining returns the channel closed when the server starts shutting down
// (G5). Stream handlers select on it and end with Unavailable ("server
// draining"), so clients reconnect to another replica. Outside an RPC it
// returns nil, which never fires.
func Draining(ctx context.Context) <-chan struct{} {
	ch, _ := ctx.Value(drainingKey{}).(<-chan struct{})
	return ch
}
