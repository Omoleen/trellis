package auth_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/auth"
)

func user(perms ...string) *auth.Principal {
	set := map[string]struct{}{}
	for _, p := range perms {
		set[p] = struct{}{}
	}
	return &auth.Principal{ActorID: uuid.New(), TenantID: uuid.New(), Kind: auth.KindUser, Permissions: set}
}

func TestPolicies(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name      string
		policy    auth.Policy
		principal *auth.Principal
		want      error // nil: allowed
	}{
		{"public, anonymous", auth.Public(), nil, nil},
		{"authenticated, anonymous", auth.Authenticated(), nil, apperr.ErrUnauthenticated},
		{"authenticated, user", auth.Authenticated(), user(), nil},
		{"require, anonymous", auth.Require("billing.invoices.read"), nil, apperr.ErrUnauthenticated},
		{"require, holds it", auth.Require("billing.invoices.read"), user("billing.invoices.read"), nil},
		{"require, lacks it", auth.Require("billing.invoices.read"), user("billing.invoices.write"), apperr.ErrForbidden},
		{"require all, holds one", auth.Require("a", "b"), user("a"), apperr.ErrForbidden},
		{"require all, holds both", auth.Require("a", "b"), user("a", "b"), nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			err := c.policy.Check(c.principal)
			if c.want == nil && err != nil {
				t.Fatalf("denied: %v", err)
			}
			if c.want != nil && !errors.Is(err, c.want) {
				t.Fatalf("got %v, want %v", err, c.want)
			}
		})
	}
}

func TestTheZeroPolicyIsInvalidAndDeniesEveryone(t *testing.T) {
	t.Parallel()
	var p auth.Policy
	if p.Valid() {
		t.Fatal("zero Policy reports valid")
	}
	if err := p.Check(user("anything")); err == nil {
		t.Fatal("zero Policy allowed a call")
	}
	for _, valid := range []auth.Policy{auth.Public(), auth.Authenticated(), auth.Require("x")} {
		if !valid.Valid() {
			t.Fatalf("%+v reports invalid", valid)
		}
	}
}

func TestRequireNeedsAPermission(t *testing.T) {
	t.Parallel()
	defer func() {
		if recover() == nil {
			t.Fatal("auth.Require() with no permissions did not panic")
		}
	}()
	auth.Require()
}

func TestSystemPrincipal(t *testing.T) {
	t.Parallel()
	tenant, user := uuid.New(), uuid.New()
	p := auth.System("job:billing.send_invoice_email", tenant, user, "billing.invoices.read")
	if p.Kind != auth.KindSystem || p.TenantID != tenant || p.OnBehalfOf != user {
		t.Fatalf("got %+v", p)
	}
	if !p.HasPermission("billing.invoices.read") || p.HasPermission("billing.invoices.write") {
		t.Fatal("permissions are not exactly the listed ones")
	}
	again := auth.System("job:billing.send_invoice_email", uuid.New(), uuid.Nil)
	other := auth.System("job:orders.sync", tenant, user)
	if p.ActorID != again.ActorID || p.ActorID == other.ActorID || p.ActorID == uuid.Nil {
		t.Fatal("system actor IDs must be stable per name and differ between names")
	}
}

func TestPrincipalInContext(t *testing.T) {
	t.Parallel()
	if _, ok := auth.PrincipalFromContext(context.Background()); ok {
		t.Fatal("found a principal in an empty context")
	}
	p := *user("x")
	got, ok := auth.PrincipalFromContext(auth.WithPrincipal(context.Background(), p))
	if !ok || got.ActorID != p.ActorID {
		t.Fatalf("got %+v, %v", got, ok)
	}
}
