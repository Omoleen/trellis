package idempotency

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/httpx"
)

const (
	Header       = "Idempotency-Key"
	ReplayHeader = "Idempotent-Replayed"
	maxBody      = 1 << 20
)

var validKey = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,255}$`)

// HTTP wraps one route's handler: a mutating request carrying an
// Idempotency-Key runs once and is replayed after. Wrap the handler passed to
// httpx.Router.Handle, so authentication and the route's policy run before a
// replay is served:
//
//	rt.Handle("POST", "/v1/invoices", auth.Require("billing.invoices.write"),
//		idempotency.HTTP(store, "billing.invoices.create", logger)(h.createInvoice))
//
// operation names the route in the key's scope.
func HTTP(s *Store, operation string, logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := r.Header.Get(Header)
			if key == "" || r.Method == http.MethodGet || r.Method == http.MethodHead || r.Method == http.MethodOptions {
				next.ServeHTTP(w, r)
				return
			}
			p, ok := auth.PrincipalFromContext(r.Context())
			if !ok {
				next.ServeHTTP(w, r) // anonymous: the policy decides; nothing to scope by
				return
			}
			if !validKey.MatchString(key) {
				httpx.WriteError(w, r, logger, apperr.Invalid("invalid Idempotency-Key",
					apperr.FieldViolation{Field: Header, Description: "1-255 characters: letters, digits, . _ : -"}))
				return
			}
			body, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
			if err != nil || len(body) > maxBody {
				httpx.WriteError(w, r, logger, apperr.Invalid("request body too large for an idempotent request"))
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			sum := sha256.Sum256(append([]byte(r.Method+" "+r.URL.RequestURI()+"\n"), body...))
			req := Request{Scope: ScopeFor(p, operation), Key: key, Hash: sum[:]}

			rec := &recorder{header: http.Header{}, code: http.StatusOK}
			resp, replayed, err := s.Do(r.Context(), req, func(ctx context.Context) (Response, error) {
				next.ServeHTTP(rec, r.WithContext(ctx))
				if rec.code >= 500 {
					return Response{}, errServer // not stored: the client may retry
				}
				return Response{Code: rec.code, Body: rec.body.Bytes()}, nil
			})
			switch {
			case errors.Is(err, errServer):
				rec.flush(w)
			case err != nil:
				httpx.WriteError(w, r, logger, err)
			case replayed:
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set(ReplayHeader, "true")
				w.WriteHeader(resp.Code)
				_, _ = w.Write(resp.Body)
			default:
				rec.flush(w)
			}
		})
	}
}

// errServer marks a 5xx: the response is passed through and not stored.
var errServer = errors.New("idempotency: server error, not stored")

// recorder buffers the handler's response so it can be stored, then writes it.
type recorder struct {
	header http.Header
	code   int
	body   bytes.Buffer
	wrote  bool
}

func (r *recorder) Header() http.Header { return r.header }

func (r *recorder) WriteHeader(code int) {
	if !r.wrote {
		r.code, r.wrote = code, true
	}
}

func (r *recorder) Write(b []byte) (int, error) {
	r.WriteHeader(http.StatusOK)
	return r.body.Write(b)
}

func (r *recorder) flush(w http.ResponseWriter) {
	for k, v := range r.header {
		w.Header()[k] = v
	}
	w.WriteHeader(r.code)
	_, _ = w.Write(r.body.Bytes())
}
