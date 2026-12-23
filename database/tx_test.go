package database_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/database"
)

func TestTenantRefusesNilID(t *testing.T) {
	t.Parallel()
	defer func() {
		if recover() == nil {
			t.Fatal("database.Tenant(uuid.Nil) did not panic")
		}
	}()
	database.Tenant(uuid.Nil)
}

func TestNewTxManagerRefusesUnsafeRoleNames(t *testing.T) {
	t.Parallel()
	for _, role := range []string{"", "Billing", "billing; DROP TABLE x", "1billing", `billing"rw`} {
		t.Run(role, func(t *testing.T) {
			t.Parallel()
			defer func() {
				if recover() == nil {
					t.Fatalf("role %q accepted", role)
				}
			}()
			database.NewTxManager(nil, nil, role, false)
		})
	}
}

func TestOutsideATransaction(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	m := database.NewTxManager(nil, nil, "billing_rw", false)
	if database.InTx(ctx) {
		t.Fatal("InTx true outside a transaction")
	}
	if _, ok := database.TxFromContext(ctx); ok {
		t.Fatal("TxFromContext found a transaction")
	}
	if _, ok := database.CurrentTenant(ctx); ok {
		t.Fatal("CurrentTenant found a tenant")
	}
	if err := database.BeforeCommit(ctx, func(context.Context) error { return nil }); !errors.Is(err, database.ErrNoTx) {
		t.Fatalf("BeforeCommit: got %v, want ErrNoTx", err)
	}
	if err := database.AfterCommit(ctx, func(context.Context) {}); !errors.Is(err, database.ErrNoTx) {
		t.Fatalf("AfterCommit: got %v, want ErrNoTx", err)
	}
	if err := m.Savepoint(ctx, func(context.Context) error { return nil }); !errors.Is(err, database.ErrNoTx) {
		t.Fatalf("Savepoint: got %v, want ErrNoTx", err)
	}
}

func TestConsistencyTokenRoundTrip(t *testing.T) {
	t.Parallel()
	_, c := database.WithConsistency(context.Background(), "0/16B3748")
	if got := c.Token(); got != "0/16B3748" {
		t.Fatalf("Token = %q", got)
	}
}

func TestNewPoolRejectsBadURL(t *testing.T) {
	t.Parallel()
	if _, err := database.NewPool(context.Background(), "postgres://%zz", "x", 1, 0); err == nil {
		t.Fatal("bad URL accepted")
	}
}

// An app without tenants runs with no tenant setting, like the platform.
func TestAppScopeHasNoTenant(t *testing.T) {
	t.Parallel()
	if database.App() != database.Platform() {
		t.Fatal("App() sets a tenant")
	}
	if database.App() == database.Tenant(uuid.New()) {
		t.Fatal("App() equals a tenant scope")
	}
}
