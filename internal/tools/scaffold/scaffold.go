// Package scaffold is `trellis new app|domain|feature`: it writes the
// app-owned code the platform expects (BASE §2.1, §2.2), from templates
// proven by examples/shop. Generated code is the app's to change.
package scaffold

import (
	"bytes"
	"embed"
	"errors"
	"fmt"
	"go/format"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"text/template"
	"unicode"

	"github.com/omoleen/trellis/internal/tools/tenancy"
)

//go:embed all:templates
var templates embed.FS

// data is what templates see.
type data struct {
	Module, Name, Package        string
	TrellisVersion, TrellisPath  string
	BuildContext, Dockerfile     string
	AppDir                       string
	Domain, DomainPascal         string
	Feature, FeaturePascal       string
	Entity, EntityLower, RowType string
	Tenancy                      tenancy.Mode // the app's trellis.yaml
}

var ident = regexp.MustCompile(`^[a-z][a-z0-9]{0,30}$`)

// Names a domain or feature cannot take: Postgres schemas the platform uses,
// Go keywords, and the app's own package names.
var reserved = []string{"platform", "river", "public", "information_schema", "app", "config", "module", "internal",
	"transport", "clients", "features", "db", "migrations", "tasks", "httpapi",
	"break", "case", "chan", "const", "continue", "default", "defer", "else", "fallthrough", "for", "func", "go",
	"goto", "if", "import", "interface", "map", "package", "range", "return", "select", "struct", "switch", "type", "var"}

func checkName(kind, name string) error {
	if !ident.MatchString(name) {
		return fmt.Errorf("%s name %q: lowercase letters and digits, starting with a letter (it is a Go package and a Postgres schema or table)", kind, name)
	}
	if slices.Contains(reserved, name) || strings.HasPrefix(name, "pg") {
		return fmt.Errorf("%s name %q is reserved", kind, name)
	}
	return nil
}

func pascal(s string) string {
	var b strings.Builder
	up := true
	for _, r := range s {
		if r == '_' || r == '-' {
			up = true
			continue
		}
		if up {
			r = unicode.ToUpper(r)
			up = false
		}
		b.WriteRune(r)
	}
	return b.String()
}

// render writes every template under dir (in templates/) to out, naming
// files by rename (template path without .tmpl -> output path; "" skips).
func render(dir string, d data, out string, rename func(string) string) ([]string, error) {
	var written []string
	err := fs.WalkDir(templates, path.Join("templates", dir), func(p string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return err
		}
		rel := strings.TrimSuffix(strings.TrimPrefix(p, "templates/"+dir+"/"), ".tmpl")
		target := rename(rel)
		if target == "" {
			return nil
		}
		raw, err := templates.ReadFile(p)
		if err != nil {
			return err
		}
		body, err := execute(p, string(raw), d)
		if err != nil {
			return err
		}
		full := filepath.Join(out, filepath.FromSlash(target))
		if _, err := os.Stat(full); err == nil {
			return fmt.Errorf("%s already exists", full)
		}
		if err := writeFile(full, body); err != nil {
			return err
		}
		written = append(written, target)
		return nil
	})
	return written, err
}

func execute(name, text string, d data) ([]byte, error) {
	t, err := template.New(name).Delims("[[", "]]").Option("missingkey=error").Parse(text)
	if err != nil {
		return nil, err
	}
	var b bytes.Buffer
	if err := t.Execute(&b, d); err != nil {
		return nil, err
	}
	if strings.HasSuffix(name, ".go.tmpl") {
		return format.Source(b.Bytes())
	}
	return b.Bytes(), nil
}

func writeFile(full string, body []byte) error {
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		return err
	}
	return os.WriteFile(full, body, 0o644)
}

// moduleOf reads the app's module path from root/go.mod.
func moduleOf(root string) (string, error) {
	raw, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		return "", fmt.Errorf("not an app root (no go.mod): %w", err)
	}
	for _, l := range strings.Split(string(raw), "\n") {
		if m, ok := strings.CutPrefix(strings.TrimSpace(l), "module "); ok {
			return strings.TrimSpace(m), nil
		}
	}
	return "", errors.New("go.mod has no module line")
}

var migrationNumber = regexp.MustCompile(`^(\d{5})_`)

// nextMigration is the next free NNNNN prefix in root/migrations.
func nextMigration(root string) (string, error) {
	entries, err := os.ReadDir(filepath.Join(root, "migrations"))
	if err != nil {
		return "", err
	}
	high := 0
	for _, e := range entries {
		if m := migrationNumber.FindStringSubmatch(e.Name()); m != nil {
			var n int
			_, _ = fmt.Sscanf(m[1], "%d", &n) // five digits: always parses
			high = max(high, n)
		}
	}
	return fmt.Sprintf("%05d", high+1), nil
}
