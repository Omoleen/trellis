package httpx_test

import (
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/httpx"
)

func TestDecodeJSON(t *testing.T) {
	t.Parallel()
	type body struct {
		Name string `json:"name"`
	}
	decode := func(contentType, payload string) (body, error) {
		r := httptest.NewRequestWithContext(t.Context(), "POST", "/", strings.NewReader(payload))
		if contentType != "" {
			r.Header.Set("Content-Type", contentType)
		}
		var b body
		return b, httpx.DecodeJSON(httptest.NewRecorder(), r, 32, &b)
	}
	if b, err := decode("application/json; charset=utf-8", `{"name":"a"}`); err != nil || b.Name != "a" {
		t.Fatalf("a valid body: %+v %v", b, err)
	}
	for name, c := range map[string][2]string{
		"no content type":  {"", `{"name":"a"}`},
		"another type":     {"text/plain", `{"name":"a"}`},
		"an unknown field": {"application/json", `{"name":"a","x":1}`},
		"two values":       {"application/json", `{"name":"a"}{"name":"b"}`},
		"too large":        {"application/json", `{"name":"` + strings.Repeat("a", 64) + `"}`},
		"not json":         {"application/json", `name=a`},
	} {
		if _, err := decode(c[0], c[1]); !errors.Is(err, apperr.ErrInvalidInput) {
			t.Errorf("%s: err = %v, want invalid input", name, err)
		}
	}
}
