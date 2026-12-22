package auth

import (
	"context"

	"github.com/google/uuid"
)

type Kind string

const (
	KindUser    Kind = "user"
	KindService Kind = "service"
	KindSystem  Kind = "system"
)

type Principal struct {
	ActorID     uuid.UUID
	TenantID    uuid.UUID
	Kind        Kind
	ClientID    string    // OAuth client that obtained the token (which app or agent)
	OnBehalfOf  uuid.UUID // System principals: the user who caused the work; else uuid.Nil
	Roles       []string
	Permissions map[string]struct{}
	Scopes      []string
}

func (p Principal) HasPermission(perm string) bool {
	_, ok := p.Permissions[perm]
	return ok
}

var systemNamespace = uuid.MustParse("6f1c2a9e-3d4b-4c5a-9e8f-7a6b5c4d3e2f")

// System builds the principal a job or schedule acts as: a stable actor ID per
// name, one tenant, an explicit permission list, and the user it acts for.
func System(name string, tenantID, onBehalfOf uuid.UUID, perms ...string) Principal {
	set := make(map[string]struct{}, len(perms))
	for _, p := range perms {
		set[p] = struct{}{}
	}
	return Principal{
		ActorID:     uuid.NewSHA1(systemNamespace, []byte(name)),
		TenantID:    tenantID,
		Kind:        KindSystem,
		OnBehalfOf:  onBehalfOf,
		Permissions: set,
	}
}

type principalKey struct{}

func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

func PrincipalFromContext(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(Principal)
	return p, ok
}
