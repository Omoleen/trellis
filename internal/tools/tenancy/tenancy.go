// Package tenancy is an app's tenancy choice (ADR-6, DATA §3.2), made at
// `trellis new app --tenancy` and recorded in the app's trellis.yaml. The
// generator and the checks read it.
package tenancy

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"gopkg.in/yaml.v3"
)

// Mode is how an app separates its tenants.
type Mode string

const (
	// RLS: every domain table has tenant_id and a forced row-level security
	// policy; transactions run as database.Tenant. The default.
	RLS Mode = "rls"
	// None: one organisation per deployment. Tables have no tenant_id and
	// no policy; transactions run as database.App.
	None Mode = "none"
)

// File is the app-root file that records the choice.
const File = "trellis.yaml"

// Parse checks a --tenancy value; "" is the default, RLS.
func Parse(s string) (Mode, error) {
	switch Mode(s) {
	case "", RLS:
		return RLS, nil
	case None:
		return None, nil
	}
	return "", fmt.Errorf("tenancy %q: rls or none", s)
}

type config struct {
	Tenancy string `yaml:"tenancy"`
}

// Read returns the choice recorded in root's trellis.yaml. An app without
// the file predates the choice: it is RLS.
func Read(root string) (Mode, error) {
	raw, err := os.ReadFile(filepath.Join(root, File))
	if errors.Is(err, fs.ErrNotExist) {
		return RLS, nil
	}
	if err != nil {
		return "", err
	}
	var c config
	if err := yaml.Unmarshal(raw, &c); err != nil {
		return "", fmt.Errorf("%s: %w", File, err)
	}
	m, err := Parse(c.Tenancy)
	if err != nil {
		return "", fmt.Errorf("%s: %w", File, err)
	}
	return m, nil
}
