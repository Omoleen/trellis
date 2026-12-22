package httpx

import (
	"net/http"
	"regexp"

	"github.com/omoleen/trellis/database"
)

const (
	ConsistencyHeader = "X-Consistency-Token"
	consistencyCookie = "cst"
)

// A Postgres LSN as text: two hex numbers, "16/B374D848".
var validLSN = regexp.MustCompile(`^[0-9A-F]{1,8}/[0-9A-F]{1,8}$`)

// Consistency carries the read-your-writes token (§10.8). It reads the token
// from the header or the cst cookie, ignoring anything that is not an LSN,
// and returns the current token on the response: as the header for API
// clients and as an HttpOnly cookie for browsers.
func Consistency(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := r.Header.Get(ConsistencyHeader)
		if token == "" {
			if c, err := r.Cookie(consistencyCookie); err == nil {
				token = c.Value
			}
		}
		if !validLSN.MatchString(token) {
			token = ""
		}
		ctx, c := database.WithConsistency(r.Context(), token)
		next.ServeHTTP(&tokenWriter{ResponseWriter: w, c: c}, r.WithContext(ctx))
	})
}

// tokenWriter sets the token headers just before the status line, after the
// handler's write transactions have committed.
type tokenWriter struct {
	http.ResponseWriter
	c    *database.Consistency
	sent bool
}

func (t *tokenWriter) WriteHeader(code int) {
	t.setToken()
	t.ResponseWriter.WriteHeader(code)
}

func (t *tokenWriter) Write(b []byte) (int, error) {
	t.setToken()
	return t.ResponseWriter.Write(b)
}

func (t *tokenWriter) setToken() {
	if t.sent {
		return
	}
	t.sent = true
	token := t.c.Token()
	if token == "" {
		return
	}
	t.Header().Set(ConsistencyHeader, token)
	http.SetCookie(t.ResponseWriter, &http.Cookie{
		Name: consistencyCookie, Value: token, Path: "/",
		HttpOnly: true, Secure: true, SameSite: http.SameSiteLaxMode,
	})
}

// Unwrap lets http.ResponseController reach Flush and deadlines (SSE).
func (t *tokenWriter) Unwrap() http.ResponseWriter { return t.ResponseWriter }
