//go:build integration

package app_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/testkit"

	"github.com/omoleen/trellis/examples/shop/internal/domains/billing"
	"github.com/omoleen/trellis/examples/shop/internal/domains/orders"
)

// Under concurrent load every order is invoiced: no event between the two
// domains is lost while the worker dispatches.
func TestEveryOrderUnderLoadIsInvoiced(t *testing.T) {
	s := startWith(t, false) // the worker starts once the load is under way
	clerk := caller{s: s, token: s.issuer.Token(t, testkit.TokenClaims{Subject: uuid.New(), Tenant: uuid.New(), Audience: audience,
		Permissions: []string{orders.PermOrdersWrite, orders.PermOrdersRead, billing.PermInvoicesRead}})}
	const clients, each = 32, 47
	var wg sync.WaitGroup
	var placedSoFar atomic.Int64
	for range clients {
		wg.Go(func() {
			for range each {
				if code, _, _ := clerk.do(t, "POST", "/v1/orders", map[string]any{
					"customer_id": uuid.New(), "lines": []map[string]any{{"sku": "X", "quantity": 1, "unit_cents": 100}},
				}); code != 201 {
					t.Errorf("place: %d", code)
				}
				placedSoFar.Add(1)
			}
		})
	}
	testkit.Eventually(t, 30*time.Second, func() (bool, error) { return placedSoFar.Load() >= 300, nil })
	s.startWorker()
	wg.Wait()
	var placed, invoiced int
	testkit.Eventually(t, 60*time.Second, func() (bool, error) {
		err := s.db.QueryRow(context.Background(), `SELECT count(*), count(*) FILTER (WHERE status = 'invoiced') FROM orders.orders`).Scan(&placed, &invoiced)
		return err == nil && invoiced == clients*each, nil
	})
}
