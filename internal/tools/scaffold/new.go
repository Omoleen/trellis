package scaffold

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"strings"

	"golang.org/x/mod/semver"

	"github.com/omoleen/trellis/internal/tools/addmigrations"
	"github.com/omoleen/trellis/internal/tools/tenancy"
	"github.com/omoleen/trellis/migrations"
)

// Runner runs a command in dir; the CLI passes one that streams its output.
type Runner func(ctx context.Context, dir string, name string, args ...string) error

// Exec is the Runner the CLI uses.
func Exec(ctx context.Context, dir string, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %s: %w\n%s", name, strings.Join(args, " "), err, out)
	}
	return nil
}

type AppOptions struct {
	Dir            string // created; must not exist or be empty
	Module         string // e.g. github.com/you/shop
	Name           string // defaults to the directory's name
	TrellisVersion string // defaults to v0.0.0
	TrellisPath    string // a local platform checkout: adds a replace directive
	Tenancy        string // rls (the default) or none: recorded in trellis.yaml (ADR-6)
}

// The platform's tools every app pins (go tool ...).
var tools = []string{"github.com/omoleen/trellis/cmd/trellis", "github.com/sqlc-dev/sqlc/cmd/sqlc@v1.31.1", "github.com/air-verse/air@v1.68.0"}

var appName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,40}$`)

// NewApp writes a new app with no domains yet, copies the platform's core
// migrations, pins the tools and tidies the module.
func NewApp(ctx context.Context, o AppOptions, run Runner) ([]string, error) {
	if o.Module == "" {
		return nil, fmt.Errorf("a module path is required (-module github.com/you/%s)", filepath.Base(o.Dir))
	}
	if o.Name == "" {
		o.Name = filepath.Base(o.Dir)
	}
	if !appName.MatchString(o.Name) {
		return nil, fmt.Errorf("app name %q: lowercase letters, digits and dashes (it names the database and the compose project)", o.Name)
	}
	mode, err := tenancy.Parse(o.Tenancy)
	if err != nil {
		return nil, err
	}
	if entries, err := os.ReadDir(o.Dir); err == nil && len(entries) > 0 {
		return nil, fmt.Errorf("%s is not empty", o.Dir)
	}
	if o.TrellisVersion == "" {
		o.TrellisVersion = platformVersion()
	}
	if o.TrellisVersion == "" && o.TrellisPath == "" {
		return nil, errors.New("this trellis is a development build with no version: pass -trellis <checkout>, " +
			"or install a release (go install github.com/omoleen/trellis/cmd/trellis@latest)")
	}
	if o.TrellisVersion == "" {
		o.TrellisVersion = "v0.0.0" // replaced by the checkout
	}
	if o.TrellisPath != "" {
		abs, err := filepath.Abs(o.TrellisPath)
		if err != nil {
			return nil, err
		}
		o.TrellisPath = abs
	}
	d := data{Module: o.Module, Name: o.Name, Package: strings.ReplaceAll(o.Name, "-", ""),
		TrellisVersion: o.TrellisVersion, TrellisPath: o.TrellisPath,
		BuildContext: "..", Dockerfile: "Dockerfile", AppDir: ".", Tenancy: mode}
	written, err := render("app", d, o.Dir, func(rel string) string {
		if rel == "gitignore" {
			return ".gitignore"
		}
		return rel
	})
	if err != nil {
		return written, err
	}
	core, err := addmigrations.Copy(migrations.FS, filepath.Join(o.Dir, "migrations"))
	for _, c := range core {
		written = append(written, "migrations/"+c)
	}
	if err != nil {
		return written, err
	}
	for _, t := range tools {
		if err := run(ctx, o.Dir, "go", "get", "-tool", t); err != nil {
			return written, err
		}
	}
	return written, run(ctx, o.Dir, "go", "mod", "tidy")
}

func isCore(name string) bool {
	_, err := fs.Stat(migrations.FS, name)
	return err == nil
}

// NewDomain adds a domain with no features: its root package, ownership
// file, transport, module, schema migration, and its line in modules.go.
func NewDomain(root, domain string) ([]string, error) {
	if err := checkName("domain", domain); err != nil {
		return nil, err
	}
	mod, err := moduleOf(root)
	if err != nil {
		return nil, err
	}
	dir := filepath.Join(root, "internal", "domains", domain)
	if _, err := os.Stat(dir); err == nil {
		return nil, fmt.Errorf("domain %s already exists", domain)
	}
	mode, err := tenancy.Read(root)
	if err != nil {
		return nil, err
	}
	d := data{Module: mod, Domain: domain, DomainPascal: pascal(domain), Tenancy: mode}
	num, err := nextMigration(root)
	if err != nil {
		return nil, err
	}
	migration := "migrations/" + num + "_schema_create_" + domain + ".sql"
	written, err := render("domain", d, root, func(rel string) string {
		switch rel {
		case "root.go":
			return "internal/domains/" + domain + "/" + domain + ".go"
		case "migration.sql":
			return migration
		case "openapi.yaml":
			return "api/openapi/" + domain + ".yaml"
		}
		return "internal/domains/" + domain + "/" + rel
	})
	if err != nil {
		return written, err
	}
	err = goEdit(filepath.Join(root, "internal", "app", "modules.go"), map[string]string{
		"modules": fmt.Sprintf("%[1]s := %[1]smodule.New(%[1]smodule.Deps{Pool: i.DB, Strict: strict(i, %[1]q), Queue: i.Queue,\n\tBus: i.Events, Idempotency: i.Idempotency, Logger: i.Logger})\nmods = append(mods, %[1]s)", domain),
	}, domain+"module "+mod+"/internal/domains/"+domain+"/module")
	if err != nil {
		return written, err
	}
	written = append(written, "internal/app/modules.go")
	return append(written, "sqlc.yaml"), sqlcAdd(root, migration, nil)
}

// NewFeature adds a write feature to a domain: an entity with its rules, a
// table it owns (migration, RLS unless the app has no tenants, grants,
// ownership.yaml), its sqlc queries
// and repository, a service with permission checks, two REST routes, and
// unit and integration tests. run executes sqlc.
func NewFeature(ctx context.Context, root, domain, feature, entity string, run Runner) ([]string, error) {
	if err := checkName("feature", feature); err != nil {
		return nil, err
	}
	mod, err := moduleOf(root)
	if err != nil {
		return nil, err
	}
	ddir := filepath.Join(root, "internal", "domains", domain)
	if _, err := os.Stat(filepath.Join(ddir, "ownership.yaml")); err != nil {
		return nil, fmt.Errorf("no domain %s (trellis new domain %s)", domain, domain)
	}
	others, _ := filepath.Glob(filepath.Join(root, "internal", "domains", "*", "features", feature))
	if len(others) > 0 {
		return nil, fmt.Errorf("a feature named %s exists (%s): its routes would collide at /v1/%s", feature, others[0], feature)
	}
	if entity == "" {
		entity = pascal(strings.TrimSuffix(feature, "s"))
	}
	if !regexp.MustCompile(`^[A-Z][A-Za-z0-9]*$`).MatchString(entity) {
		return nil, fmt.Errorf("entity %q: an exported Go type name", entity)
	}
	mode, err := tenancy.Read(root)
	if err != nil {
		return nil, err
	}
	d := data{Module: mod, Domain: domain, DomainPascal: pascal(domain), Feature: feature, FeaturePascal: pascal(feature),
		Entity: entity, EntityLower: strings.ToLower(entity[:1]) + entity[1:], Tenancy: mode}
	num, err := nextMigration(root)
	if err != nil {
		return nil, err
	}
	migration := "migrations/" + num + "_schema_create_" + domain + "_" + feature + ".sql"
	fdir := "internal/domains/" + domain + "/features/" + feature + "/"
	_, handlersErr := os.Stat(filepath.Join(ddir, "transport", "httpapi", "handlers.go"))
	written, err := render("feature", d, root, func(rel string) string {
		switch rel {
		case "entity.go":
			return fdir + feature + ".go"
		case "entity_test.go":
			return fdir + feature + "_test.go"
		case "queries.sql", "service.go":
			return fdir + rel
		case "repository.go":
			return "" // after sqlc: it names sqlc's row type
		case "httpapi.go":
			return "internal/domains/" + domain + "/transport/httpapi/" + feature + ".go"
		case "httpapi_handlers.go":
			if handlersErr == nil {
				return ""
			}
			return "internal/domains/" + domain + "/transport/httpapi/handlers.go"
		case "migration.sql":
			return migration
		case "integration_test.go":
			return "internal/app/" + domain + "_" + feature + "_integration_test.go"
		case "openapi_paths.yaml":
			return "" // merged into the domain's document below
		}
		return ""
	})
	if err != nil {
		return written, err
	}
	fp, fimport := pascal(feature), mod+"/internal/domains/"+domain+"/features/"+feature
	edits := []struct {
		file    string
		inserts map[string]string
		imports []string
	}{
		{"transport/features.go", map[string]string{"features": fp + " *" + feature + ".Service"}, []string{fimport}},
		{"module/module.go", map[string]string{"services": fmt.Sprintf("%s: %s.NewService(tx, %s.NewRepository(tx)),", fp, feature, feature)}, []string{fimport}},
		{"transport/httpapi/register.go", map[string]string{"routes": routes(domain, feature, fp, entity, handlersErr != nil)},
			[]string{"net/http", "github.com/omoleen/trellis/auth", mod + "/internal/domains/" + domain}},
	}
	perms := fmt.Sprintf("\n// Permissions of the %[1]s feature.\nconst (\n\tPerm%[2]sRead  = %[3]q\n\tPerm%[2]sWrite = %[4]q\n)",
		feature, fp, domain+"."+feature+".read", domain+"."+feature+".write")
	if err := appendText(filepath.Join(ddir, domain+".go"), perms); err != nil {
		return written, err
	}
	written = append(written, "internal/domains/"+domain+"/"+domain+".go")
	for _, e := range edits {
		if err := goEdit(filepath.Join(ddir, e.file), e.inserts, e.imports...); err != nil {
			return written, err
		}
		written = append(written, "internal/domains/"+domain+"/"+e.file)
	}
	if err := openapiAdd(root, domain, d); err != nil {
		return written, err
	}
	written = append(written, "api/openapi/"+domain+".yaml")
	if err := appendText(filepath.Join(ddir, "ownership.yaml"), fmt.Sprintf("%s: [%s.%s]", feature, domain, feature)); err != nil {
		return written, err
	}
	if err := sqlcAdd(root, migration, &[2]string{domain, feature}); err != nil {
		return written, err
	}
	if err := run(ctx, root, "go", "tool", "sqlc", "generate"); err != nil {
		return written, err
	}
	models, err := os.ReadFile(filepath.Join(root, fdir, "db", "models.go"))
	if err != nil {
		return written, err
	}
	m := regexp.MustCompile(`(?m)^type (\w+) struct`).FindSubmatch(models)
	if m == nil {
		return written, fmt.Errorf("sqlc wrote no row type for %s.%s", domain, feature)
	}
	d.RowType = string(m[1])
	repo, err := render("feature", d, root, func(rel string) string {
		if rel == "repository.go" {
			return fdir + "repository.go"
		}
		return ""
	})
	return append(append(written, "internal/domains/"+domain+"/ownership.yaml", "sqlc.yaml", fdir+"db/"), repo...), err
}

func routes(domain, feature, fp, entity string, first bool) string {
	var b strings.Builder
	if first {
		b.WriteString("h := handlers{f: f, logger: logger}\n")
		b.WriteString("once := func(op string, fn http.HandlerFunc) http.Handler { return idempotency.HTTP(idem, op, logger)(fn) }\n")
	}
	fmt.Fprintf(&b, "rt.Handle(\"POST\", \"/v1/%[2]s\", auth.Require(%[1]s.Perm%[3]sWrite), once(\"%[1]s.%[2]s.create\", h.create%[4]s))\n", domain, feature, fp, entity)
	fmt.Fprintf(&b, "rt.Handle(\"GET\", \"/v1/%[2]s/{id}\", auth.Require(%[1]s.Perm%[3]sRead), http.HandlerFunc(h.get%[4]s))", domain, feature, fp, entity)
	return b.String()
}

// platformVersion is the platform release this binary was built from
// (go install .../cmd/trellis@v0.1.0 gives v0.1.0); "" for a development
// build, whose platform is whatever checkout it came from.
func platformVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok || info.Main.Path != "github.com/omoleen/trellis" || !semver.IsValid(info.Main.Version) || strings.Contains(info.Main.Version, "+dirty") {
		return ""
	}
	return info.Main.Version
}
