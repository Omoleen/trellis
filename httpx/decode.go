package httpx

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"

	"github.com/omoleen/trellis/apperr"
)

// DecodeJSON reads a request body into v: the Content-Type must be
// application/json, the body at most maxBytes, one JSON value with no
// fields v does not have. Every failure is an apperr.Invalid (400).
func DecodeJSON(w http.ResponseWriter, r *http.Request, maxBytes int64, v any) error {
	mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mt != "application/json" {
		return apperr.Invalid("Content-Type must be application/json")
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			return apperr.Invalid("request body is too large")
		}
		return apperr.Invalid("invalid request body: " + err.Error())
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return apperr.Invalid("request body must be one JSON value")
	}
	return nil
}
