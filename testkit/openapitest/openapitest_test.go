package openapitest_test

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/omoleen/trellis/testkit/openapitest"
)

const id = "7b0c0f5e-6a5e-4f38-9a31-2b8f1f6a7c11"

// The app under test: it answers some requests right and some wrong.
func server(t *testing.T) *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/things", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(201)
		_, _ = io.WriteString(w, `{"id":"`+id+`","name":"a"}`)
	})
	mux.HandleFunc("GET /v1/things/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.PathValue("id") == id {
			_, _ = io.WriteString(w, `{"id":"`+id+`","name":"a"}`)
			return
		}
		_, _ = io.WriteString(w, `{"id":42,"name":"a","extra":true}`) // off contract
	})
	mux.HandleFunc("GET /v1/secret", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func exchange(t *testing.T, c *openapitest.Contract, srv *httptest.Server, method, path, body string) []string {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), method, srv.URL+path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resBody, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	return c.Check(req, []byte(body), res, resBody)
}

func TestExchangesAreCheckedAgainstTheContract(t *testing.T) {
	t.Parallel()
	c := openapitest.Load(t, "testdata/things.yaml")
	srv := server(t)
	if p := exchange(t, c, srv, "POST", "/v1/things", `{"name":"a"}`); len(p) != 0 {
		t.Errorf("a matching create: %v", p)
	}
	if p := exchange(t, c, srv, "GET", "/v1/things/"+id, ""); len(p) != 0 {
		t.Errorf("a matching read: %v", p)
	}
	cases := map[string][]string{
		"request":  exchange(t, c, srv, "POST", "/v1/things", `{"name":"","colour":"red"}`),
		"response": exchange(t, c, srv, "GET", "/v1/things/00000000-0000-4000-8000-000000000009", ""),
		"route":    exchange(t, c, srv, "GET", "/v1/secret", ""),
	}
	for want, p := range cases {
		if len(p) == 0 || !strings.Contains(strings.Join(p, " "), map[string]string{
			"request": "the app answered 201 to POST /v1/things, which testdata/things.yaml refuses", "response": "response 200 to GET", "route": "in no OpenAPI document",
		}[want]) {
			t.Errorf("an off-contract %s was not reported: %v", want, p)
		}
	}
}

// The transport form fails the test it runs in.
func TestTheTransportFailsTheTest(t *testing.T) {
	t.Parallel()
	c := openapitest.Load(t, "testdata/things.yaml")
	srv := server(t)
	rec := &recorder{TB: t}
	client := &http.Client{Transport: c.Transport(rec, http.DefaultTransport)}
	req, _ := http.NewRequestWithContext(t.Context(), "GET", srv.URL+"/v1/secret", nil)
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if len(rec.errors) != 1 || !strings.Contains(rec.errors[0], "in no OpenAPI document") {
		t.Fatalf("errors = %v", rec.errors)
	}
}

type recorder struct {
	testing.TB
	errors []string
}

func (r *recorder) Errorf(format string, args ...any) {
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}
