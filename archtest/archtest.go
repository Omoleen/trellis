// Package archtest enforces the import rules of BASE §2.3 (L3) on an app
// laid out as the template is (L1, L2). Apps run it from one test:
//
//	func TestArchitecture(t *testing.T) { archtest.Check(t, ".") }
//
// Packages are classified by where they sit (internal/domains/<d>/features/
// <f>/db, ...), so the rules need no per-app configuration.
package archtest

import (
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"golang.org/x/tools/go/packages"
)

// Violation is one import, or one directory, that breaks a rule.
type Violation struct {
	Package string // the importer (or the directory)
	Imports string // the imported package; empty for layout violations
	Rule    string
}

func (v Violation) String() string {
	if v.Imports == "" {
		return fmt.Sprintf("%s: %s", v.Package, v.Rule)
	}
	return fmt.Sprintf("%s imports %s: %s", v.Package, v.Imports, v.Rule)
}

// Check fails t with every violation in the module at dir.
func Check(t testing.TB, dir string) {
	t.Helper()
	vs, err := Violations(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range vs {
		t.Error(v)
	}
}

// Violations loads the module's production packages and checks every import.
func Violations(dir string) ([]Violation, error) {
	cfg := &packages.Config{Mode: packages.NeedName | packages.NeedImports | packages.NeedModule, Dir: dir}
	pkgs, err := packages.Load(cfg, "./...")
	if err != nil {
		return nil, err
	}
	var out []Violation
	for _, p := range pkgs {
		if len(p.Errors) > 0 {
			return nil, fmt.Errorf("archtest: %s: %w", p.PkgPath, p.Errors[0])
		}
		if p.Module == nil {
			continue
		}
		mod := p.Module.Path
		from := classify(mod, p.PkgPath)
		for path := range p.Imports {
			if rule := check(from, classify(mod, path), path); rule != "" {
				out = append(out, Violation{Package: p.PkgPath, Imports: path, Rule: rule})
			}
		}
	}
	layout, err := layoutViolations(dir)
	if err != nil {
		return nil, err
	}
	out = append(out, layout...)
	slices.SortFunc(out, func(a, b Violation) int { return strings.Compare(a.String(), b.String()) })
	return out, nil
}

// layoutViolations: no mirrored tests/ tree outside e2e/ (T11).
func layoutViolations(dir string) ([]Violation, error) {
	var out []Violation
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(dir, path)
		parts := strings.Split(filepath.ToSlash(rel), "/")
		if slices.Contains([]string{"vendor", "testdata", ".git", "node_modules"}, d.Name()) || parts[0] == "e2e" {
			return filepath.SkipDir
		}
		if d.Name() == "tests" {
			out = append(out, Violation{Package: filepath.ToSlash(rel), Rule: "T11: tests live beside the code they test; only e2e/ is separate"})
		}
		return nil
	})
	return out, err
}

type kind int

const (
	external    kind = iota // stdlib or a third-party module
	trellis                 // github.com/omoleen/trellis/...
	trellisTest             // trellis test helpers (testkit, jobstest, pubsubtest)
	domainRoot
	feature
	featureDB
	featureTest
	transportPkg
	protocol
	clients
	module
	migrations
	gen
	appLevel // internal/app, internal/config, cmd/..., anything else of the app
)

type pkg struct {
	kind    kind
	domain  string
	feature string
}

func classify(mod, path string) pkg {
	inApp := path == mod || strings.HasPrefix(path, mod+"/")
	switch {
	case !inApp && strings.HasPrefix(path, "github.com/omoleen/trellis"):
		last := path[strings.LastIndex(path, "/")+1:]
		if last == "testkit" || strings.HasSuffix(last, "test") {
			return pkg{kind: trellisTest}
		}
		return pkg{kind: trellis}
	case !inApp:
		return pkg{kind: external}
	}
	rel := strings.TrimPrefix(strings.TrimPrefix(path, mod), "/")
	parts := strings.Split(rel, "/")
	switch {
	case rel == "migrations":
		return pkg{kind: migrations}
	case parts[0] == "gen":
		return pkg{kind: gen}
	case len(parts) >= 3 && parts[0] == "internal" && parts[1] == "domains":
		d := parts[2]
		rest := parts[3:]
		switch {
		case len(rest) == 0:
			return pkg{kind: domainRoot, domain: d}
		case rest[0] == "features" && len(rest) == 2:
			return pkg{kind: feature, domain: d, feature: rest[1]}
		case rest[0] == "features" && len(rest) == 3 && rest[2] == "db":
			return pkg{kind: featureDB, domain: d, feature: rest[1]}
		case rest[0] == "features" && len(rest) == 3 && rest[2] == rest[1]+"test":
			return pkg{kind: featureTest, domain: d, feature: rest[1]}
		case rest[0] == "transport" && len(rest) == 1:
			return pkg{kind: transportPkg, domain: d}
		case rest[0] == "transport" && len(rest) == 2:
			return pkg{kind: protocol, domain: d}
		case rest[0] == "clients" && len(rest) == 1:
			return pkg{kind: clients, domain: d}
		case rest[0] == "module" && len(rest) == 1:
			return pkg{kind: module, domain: d}
		}
		return pkg{kind: appLevel, domain: d} // an unexpected directory: L2 is a review matter
	}
	return pkg{kind: appLevel}
}

var testPkg = map[kind]bool{featureTest: true, trellisTest: true}

// check returns the broken rule, or "".
func check(from, to pkg, path string) string {
	sameDomain := to.domain != "" && to.domain == from.domain
	otherDomain := to.domain != "" && to.domain != from.domain
	if testPkg[to.kind] && from.kind != featureTest {
		return "production code never imports a test package"
	}
	ownDB := sameDomain && to.feature == from.feature && (from.kind == feature || from.kind == featureTest)
	if to.kind == featureDB && !ownDB {
		return "a feature's db/ is imported only by that feature (L6)"
	}
	switch from.kind {
	case domainRoot:
		if sameDomain || otherDomain {
			return "the domain root holds shared types only: it imports no part of any domain"
		}
	case featureDB:
		if to.kind != external {
			return "a db/ package imports only pgx and the standard library"
		}
	case feature:
		switch {
		case otherDomain:
			return "a feature reaches other domains only through its ports (clients/)"
		case sameDomain && (to.kind == transportPkg || to.kind == protocol || to.kind == module || to.kind == clients):
			return "a feature does not import its domain's transport, module or clients"
		case to.kind == appLevel || to.kind == gen || to.kind == migrations:
			return "a feature imports only its domain, the platform and libraries"
		}
	case transportPkg:
		allowed := to.kind == external || to.kind == trellis || (sameDomain && (to.kind == feature || to.kind == domainRoot))
		if !allowed {
			return "transport (Features) imports only its domain's features"
		}
	case protocol:
		switch {
		case otherDomain && to.kind != domainRoot:
			return "a protocol package serves its own domain; of other domains it may use only their root (event payloads)"
		case sameDomain && to.kind != transportPkg && to.kind != domainRoot && to.kind != feature:
			return "a protocol package imports transport, the domain root and features only"
		case to.kind == appLevel || to.kind == migrations:
			return "a protocol package does not import the app"
		}
	case featureTest:
		switch {
		case otherDomain:
			return "a feature's test helpers stay in their domain"
		case sameDomain && !ownFeatureOrRoot(from, to):
			return "a feature's test helpers import only that feature, its db/ and the domain root"
		}
	case clients:
		switch {
		case to.kind == transportPkg || to.kind == protocol || to.kind == module || (to.kind == clients && otherDomain):
			return "clients/ use other domains' root and feature packages only"
		case to.kind == appLevel || to.kind == migrations:
			return "clients/ do not import the app"
		}
	case module:
		switch {
		case otherDomain:
			return "a module wires its own domain; other domains arrive through clients/"
		case to.kind == appLevel || to.kind == migrations:
			return "a module does not import the app"
		}
	case migrations:
		stdlib := !strings.Contains(strings.Split(path, "/")[0], ".")
		allowed := path == "github.com/omoleen/trellis/database/backfill" ||
			(to.kind == external && (stdlib || strings.HasPrefix(path, "github.com/pressly/goose")))
		if !allowed {
			return "migrations import only trellis/database/backfill, goose and the standard library (M4)"
		}
	default: // the app (anything goes, except test packages, checked above) and imported packages
	}
	return ""
}

func ownFeatureOrRoot(from, to pkg) bool {
	return (to.kind == feature && to.feature == from.feature) || to.kind == domainRoot || to.kind == featureDB
}
