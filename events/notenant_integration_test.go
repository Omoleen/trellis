//go:build integration

package events_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/auth"
	"github.com/omoleen/trellis/database"
	"github.com/omoleen/trellis/events"
	"github.com/omoleen/trellis/testkit"
)

// An app without tenants (--tenancy=none) publishes from database.App()
// transactions: the event has the nil tenant, and so does its delivery.
func TestAnAppWithoutTenantsPublishesAndReceives(t *testing.T) {
	t.Parallel()
	for _, retain := range []bool{true, false} {
		w := newWorld(t)
		app := auth.Principal{ActorID: uuid.New(), Kind: auth.KindUser} // TenantID uuid.Nil
		var in inbox
		sub := events.Subscription{
			EventType: "billing.invoice.created", Name: "orders.no_tenant", Tx: w.orders, From: "now",
			Handle: func(ctx context.Context, p auth.Principal, e events.Envelope) error {
				ev, err := events.Decode[InvoiceCreatedV1](e)
				if err != nil {
					return err
				}
				if _, ok := database.CurrentTenant(ctx); ok || p.TenantID != uuid.Nil || e.TenantID != uuid.Nil {
					return errors.New("delivered with a tenant")
				}
				in.mu.Lock()
				in.got = append(in.got, ev.TotalCents)
				in.mu.Unlock()
				return nil
			},
		}
		b := w.startWith(t, retain, true, sub)
		err := w.billing.WithinTx(context.Background(), database.App(), func(ctx context.Context) error {
			return events.Publish(ctx, b.bus, app, uuid.New(), 1, InvoiceCreatedV1{InvoiceID: uuid.New(), TotalCents: 5})
		})
		if err != nil {
			t.Fatalf("retain=%v: publish: %v", retain, err)
		}
		if retain {
			dispatchUntil(t, b, 1)
		}
		testkit.Eventually(t, 30*time.Second, func() (bool, error) { return len(in.totals()) == 1, nil })
		if got := in.totals(); got[0] != 5 {
			t.Fatalf("retain=%v: delivered %v, want [5]", retain, got)
		}
	}
}

// The transaction's tenant, nil when it has none, must be the event's.
func TestPublishRefusesATenantMismatchEitherWay(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	b := w.start(t, false)
	err := w.billing.WithinTx(context.Background(), database.App(), func(ctx context.Context) error {
		return events.Publish(ctx, b.bus, w.by, uuid.New(), 1, InvoiceCreatedV1{})
	})
	if err == nil {
		t.Fatal("a transaction without a tenant published a tenant's event")
	}
	err = w.billing.WithinTx(context.Background(), database.Tenant(w.tenant), func(ctx context.Context) error {
		return events.Publish(ctx, b.bus, auth.Principal{ActorID: uuid.New()}, uuid.New(), 1, InvoiceCreatedV1{})
	})
	if err == nil {
		t.Fatal("a tenant's transaction published an event without a tenant")
	}
}
