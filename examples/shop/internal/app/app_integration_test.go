//go:build integration

package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omoleen/trellis/testkit"
	"github.com/omoleen/trellis/testkit/openapitest"

	"github.com/omoleen/trellis/examples/shop/internal/app"
	"github.com/omoleen/trellis/examples/shop/internal/config"
	"github.com/omoleen/trellis/examples/shop/internal/domains/billing"
	"github.com/omoleen/trellis/examples/shop/internal/domains/orders"
)

const audience = "https://shop.example.test"

// contract checks every exchange against api/openapi (BASE §4): a route or
// field the documents do not describe fails the test.
func contract(t *testing.T) http.RoundTripper {
	return openapitest.Load(t, "../../api/openapi/billing.yaml", "../../api/openapi/orders.yaml").Transport(t, http.DefaultTransport)
}

// shop is the whole app in one process: the API's router and a worker.
type shop struct {
	api         *httptest.Server
	issuer      *testkit.Issuer
	db          *pgxpool.Pool
	startWorker func()
}

func cfg(role string, db testkit.Database, iss *testkit.Issuer) config.Config {
	return config.Config{
		Env: "local", ServiceName: "shop", Version: "test", Role: role, InstanceID: role + "-1",
		DatabaseURL: db.AppURL, DBMaxConns: 10, DBMinConns: 0,
		OIDCIssuer: iss.URL(), APIAudience: audience,
		QueueBackend: "postgres", WorkerQueues: "default:4,events:4,external:2",
		PubSubBackend: "postgres", CacheBackend: "memory",
		RateLimitRPS: 1000, RateLimitBurst: 1000, LogLevel: "warn", LogFormat: "json", TraceSampleRatio: 1,
		ShutdownIntake: 5 * time.Second, ShutdownProcessing: 10 * time.Second, ShutdownClose: 5 * time.Second,
	}
}

func start(t *testing.T) shop { return startWith(t, true) }

// startWith starts the API, and the worker unless withWorker is false: then
// shop.startWorker starts it later.
func startWith(t *testing.T, withWorker bool) shop {
	t.Helper()
	ctx := context.Background()
	db := pg.DB(t)
	iss := testkit.NewIssuer(t)

	infra, err := app.NewInfra(ctx, cfg("api", db, iss))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = infra.Close(context.Background()) })
	handler, err := app.APIHandler(ctx, infra)
	if err != nil {
		t.Fatal(err)
	}
	api := httptest.NewServer(handler)
	t.Cleanup(api.Close)
	pool, err := pgxpool.New(ctx, db.OwnerURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if !withWorker {
		return shop{api: api, issuer: iss, db: pool, startWorker: func() { runWorker(t, db, iss) }}
	}
	runWorker(t, db, iss)
	return shop{api: api, issuer: iss, db: pool}
}

func runWorker(t *testing.T, db testkit.Database, iss *testkit.Issuer) {
	t.Helper()
	workerCtx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- app.RunWorker(workerCtx, cfg("worker", db, iss)) }()
	t.Cleanup(func() {
		stop()
		if err := <-done; err != nil {
			t.Errorf("worker: %v", err)
		}
	})
}

type caller struct {
	s     shop
	token string
}

func (c caller) do(t *testing.T, method, path string, body any, headers ...string) (int, map[string]any, http.Header) {
	t.Helper()
	var buf io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		buf = bytes.NewReader(b)
	}
	req, _ := http.NewRequestWithContext(t.Context(), method, c.s.api.URL+path, buf)
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	res, err := (&http.Client{Transport: contract(t)}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	var out map[string]any
	_ = json.NewDecoder(res.Body).Decode(&out)
	return res.StatusCode, out, res.Header
}

func TestAnOrderIsInvoicedAndTheInvoiceEmailed(t *testing.T) {
	s := start(t)
	tenant := uuid.New()
	clerk := caller{s: s, token: s.issuer.Token(t, testkit.TokenClaims{Subject: uuid.New(), Tenant: tenant, Audience: audience,
		Permissions: []string{orders.PermOrdersWrite, orders.PermOrdersRead, billing.PermInvoicesRead, billing.PermInvoicesVoid}})}

	code, order, h := clerk.do(t, "POST", "/v1/orders", map[string]any{
		"customer_id": uuid.New(),
		"lines":       []map[string]any{{"sku": "TEA-1", "quantity": 2, "unit_cents": 450}, {"sku": "MUG-3", "quantity": 1, "unit_cents": 1200}},
	}, "Idempotency-Key", "place-1")
	if code != 201 || order["total_cents"] != float64(2100) || order["status"] != "placed" || h.Get("Location") == "" {
		t.Fatalf("place order: %d %v", code, order)
	}
	orderPath := h.Get("Location")

	// orders.order.placed -> billing invoices it -> billing.invoice.created -> orders marks it invoiced.
	var got map[string]any
	testkit.Eventually(t, 30*time.Second, func() (bool, error) {
		_, got, _ = clerk.do(t, "GET", orderPath, nil)
		return got["status"] == "invoiced" && got["invoice"] != nil, nil
	})
	inv := got["invoice"].(map[string]any)
	if inv["total_cents"] != float64(2100) || inv["currency"] != "USD" || inv["status"] != "open" {
		t.Fatalf("invoice through the billing port: %v", inv)
	}

	code, list, _ := clerk.do(t, "GET", "/v1/invoices?limit=10", nil)
	items, _ := list["items"].([]any)
	if code != 200 || len(items) != 1 || items[0].(map[string]any)["line_count"] != float64(2) {
		t.Fatalf("invoice list: %d %v", code, list)
	}

	voidPath := "/v1/invoices/" + inv["id"].(string) + "/void"
	code, voided, _ := clerk.do(t, "POST", voidPath, nil, "Idempotency-Key", "void-1")
	if code != 200 || voided["status"] != "void" {
		t.Fatalf("void: %d %v", code, voided)
	}
	code, again, h := clerk.do(t, "POST", voidPath, nil, "Idempotency-Key", "void-1")
	if code != 200 || again["status"] != "void" || h.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("repeated void with the same key: %d %v %v, want the first response replayed", code, again, h)
	}
	if code, problem, _ := clerk.do(t, "POST", voidPath, nil, "Idempotency-Key", "void-2"); code != 409 {
		t.Fatalf("voiding a void invoice: %d %v, want 409", code, problem)
	}

	testkit.Eventually(t, 30*time.Second, func() (bool, error) {
		var state string
		err := s.db.QueryRow(context.Background(),
			`SELECT state::text FROM river.river_job WHERE kind = 'billing.send_invoice_email'`).Scan(&state)
		return err == nil && state == "completed", nil
	})
}

func TestTenantsAndPermissionsAreEnforced(t *testing.T) {
	s := start(t)
	a, b := uuid.New(), uuid.New()
	token := func(tenant uuid.UUID, perms ...string) caller {
		return caller{s: s, token: s.issuer.Token(t, testkit.TokenClaims{Subject: uuid.New(), Tenant: tenant, Audience: audience, Permissions: perms})}
	}
	writer := token(a, orders.PermOrdersWrite, orders.PermOrdersRead)
	_, order, h := writer.do(t, "POST", "/v1/orders", map[string]any{
		"customer_id": uuid.New(), "lines": []map[string]any{{"sku": "X", "quantity": 1, "unit_cents": 100}},
	})
	if order["id"] == nil {
		t.Fatalf("place order: %v", order)
	}
	if code, _, _ := token(b, orders.PermOrdersRead).do(t, "GET", h.Get("Location"), nil); code != 404 {
		t.Fatalf("another tenant read the order: %d, want 404", code)
	}
	if code, _, _ := token(a).do(t, "GET", h.Get("Location"), nil); code != 403 {
		t.Fatalf("without orders.orders.read: %d, want 403", code)
	}
	if code, _, _ := (caller{s: s, token: "forged"}).do(t, "GET", h.Get("Location"), nil); code != 401 {
		t.Fatalf("a forged token: %d, want 401", code)
	}
	code, problem, _ := writer.do(t, "POST", "/v1/orders", map[string]any{"customer_id": uuid.New(), "lines": []any{}})
	if code != 400 || problem["errors"] == nil {
		t.Fatalf("an order without lines: %d %v, want 400 with field errors", code, problem)
	}
	if code, _, _ := writer.do(t, "POST", "/v1/orders", map[string]any{"customer": "typo"}); code != 400 {
		t.Fatalf("an unknown field: %d, want 400", code)
	}
}

// A brand-new deployment where the API comes up first: orders placed
// before any worker has ever run are invoiced once one starts. (The
// subscription cursors exist from the API's start, so its events are not
// lost behind a cursor created later at "now".)
func TestOrdersPlacedBeforeTheFirstWorkerAreInvoiced(t *testing.T) {
	s := startWith(t, false)
	clerk := caller{s: s, token: s.issuer.Token(t, testkit.TokenClaims{Subject: uuid.New(), Tenant: uuid.New(), Audience: audience,
		Permissions: []string{orders.PermOrdersWrite, orders.PermOrdersRead, billing.PermInvoicesRead}})}
	var paths []string
	for range 3 {
		code, _, h := clerk.do(t, "POST", "/v1/orders", map[string]any{
			"customer_id": uuid.New(), "lines": []map[string]any{{"sku": "X", "quantity": 1, "unit_cents": 100}},
		})
		if code != 201 {
			t.Fatalf("place: %d", code)
		}
		paths = append(paths, h.Get("Location"))
	}
	s.startWorker()
	for _, p := range paths {
		testkit.Eventually(t, 30*time.Second, func() (bool, error) {
			_, got, _ := clerk.do(t, "GET", p, nil)
			return got["status"] == "invoiced", nil
		})
	}
}
