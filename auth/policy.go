package auth

import (
	"errors"

	"github.com/omoleen/trellis/apperr"
)

// Policy says who may call one operation. The zero value is invalid, so every
// operation has to choose explicitly.
type Policy struct {
	kind  policyKind
	perms []string
}

type policyKind int

const (
	policyUnset policyKind = iota
	policyPublic
	policyAuthenticated
	policyPermissions
)

// Public allows unauthenticated calls. Use only for health, metadata and login.
func Public() Policy { return Policy{kind: policyPublic} }

// Authenticated allows any authenticated principal; ownership is checked in the service.
func Authenticated() Policy { return Policy{kind: policyAuthenticated} }

// Require allows principals holding every listed permission.
func Require(perms ...string) Policy {
	if len(perms) == 0 {
		panic("auth.Require: at least one permission")
	}
	return Policy{kind: policyPermissions, perms: perms}
}

func (p Policy) Valid() bool { return p.kind != policyUnset }

// Check reports whether principal (nil when unauthenticated) may proceed.
func (p Policy) Check(principal *Principal) error {
	switch p.kind {
	case policyPublic:
		return nil
	case policyAuthenticated, policyPermissions:
		if principal == nil {
			return apperr.ErrUnauthenticated
		}
		for _, perm := range p.perms {
			if !principal.HasPermission(perm) {
				return apperr.Forbidden("permission denied")
			}
		}
		return nil
	default:
		return errors.New("auth: operation has no policy")
	}
}
