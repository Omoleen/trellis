// Package openapitest checks, in integration tests, that every request a
// test sends and every response the app returns match the app's OpenAPI
// documents (one per domain, BASE §4): the contract cannot drift from the
// code unnoticed.
//
//	contract := openapitest.Load(t, "../../api/openapi/billing.yaml", "../../api/openapi/orders.yaml")
//	client := &http.Client{Transport: contract.Transport(t, http.DefaultTransport)}
package openapitest

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/pb33f/libopenapi"
	validator "github.com/pb33f/libopenapi-validator"
	"github.com/pb33f/libopenapi-validator/errors"
	"github.com/pb33f/libopenapi-validator/helpers"
)

type document struct {
	file string
	v    validator.Validator
	mu   sync.Mutex // a validator is not safe for concurrent use
}

// Contract is the app's OpenAPI documents.
type Contract struct{ docs []*document }

// Load parses each document and checks it is valid OpenAPI.
func Load(t testing.TB, files ...string) *Contract {
	t.Helper()
	c := &Contract{}
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("openapitest: %v", err)
		}
		doc, err := libopenapi.NewDocument(raw)
		if err != nil {
			t.Fatalf("openapitest: %s: %v", f, err)
		}
		v, errs := validator.NewValidator(doc)
		if len(errs) > 0 {
			t.Fatalf("openapitest: %s: %v", f, errs)
		}
		if ok, verrs := v.ValidateDocument(); !ok {
			t.Fatalf("openapitest: %s is not a valid OpenAPI document: %s", f, describe(verrs))
		}
		c.docs = append(c.docs, &document{file: f, v: v})
	}
	return c
}

// Check validates one exchange against the document that declares its path:
// the response must match the operation, and a request the contract
// refuses must be refused by the app (4xx). It returns the problems found,
// empty when the exchange matches the contract.
func (c *Contract) Check(req *http.Request, reqBody []byte, res *http.Response, resBody []byte) []string {
	for _, d := range c.docs {
		d.mu.Lock()
		r := req.Clone(req.Context())
		r.Body = io.NopCloser(bytes.NewReader(reqBody))
		_, verrs := d.v.ValidateHttpRequestSync(r)
		if missingPath(verrs) {
			d.mu.Unlock()
			continue
		}
		var problems []string
		// A request the contract refuses is how a test checks validation:
		// the app must refuse it too (4xx). Accepting it is the mismatch.
		if len(verrs) > 0 && (res.StatusCode < 400 || res.StatusCode >= 500) {
			problems = append(problems, fmt.Sprintf("the app answered %d to %s %s, which %s refuses: %s", res.StatusCode, req.Method, req.URL.Path, d.file, describe(verrs)))
		}
		resCopy := *res
		resCopy.Body = io.NopCloser(bytes.NewReader(resBody))
		r.Body = io.NopCloser(bytes.NewReader(reqBody))
		if ok, verrs := d.v.ValidateHttpResponse(r, &resCopy); !ok {
			problems = append(problems, fmt.Sprintf("response %d to %s %s does not match %s: %s", res.StatusCode, req.Method, req.URL.Path, d.file, describe(verrs)))
		}
		d.mu.Unlock()
		return problems
	}
	return []string{fmt.Sprintf("%s %s is in no OpenAPI document: document the route", req.Method, req.URL.Path)}
}

// Transport wraps base: every exchange through it is checked, and a
// mismatch fails the test (it keeps running, so one run reports them all).
func (c *Contract) Transport(t testing.TB, base http.RoundTripper) http.RoundTripper {
	return roundTripper{c: c, t: t, base: base}
}

type roundTripper struct {
	c    *Contract
	t    testing.TB
	base http.RoundTripper
}

func (rt roundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	var reqBody []byte
	if req.Body != nil {
		b, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		_ = req.Body.Close()
		reqBody = b
		req.Body = io.NopCloser(bytes.NewReader(b))
	}
	res, err := rt.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	resBody, err := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if err != nil {
		return nil, err
	}
	res.Body = io.NopCloser(bytes.NewReader(resBody))
	for _, p := range rt.c.Check(req, reqBody, res, resBody) {
		rt.t.Errorf("openapitest: %s", p)
	}
	return res, nil
}

func missingPath(verrs []*errors.ValidationError) bool {
	for _, e := range verrs {
		if e.ValidationType == helpers.PathValidation && e.ValidationSubType == helpers.ValidationMissing {
			return true
		}
	}
	return false
}

func describe(verrs []*errors.ValidationError) string {
	var parts []string
	for _, e := range verrs {
		s := e.Message
		if e.Reason != "" {
			s += " (" + e.Reason + ")"
		}
		for _, se := range e.SchemaValidationErrors {
			s += "; " + se.FieldPath + ": " + se.Reason
		}
		parts = append(parts, s)
	}
	return strings.Join(parts, " | ")
}
