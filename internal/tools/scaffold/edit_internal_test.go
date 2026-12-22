package scaffold

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// White-box (T15): import placement decides whether generated files read
// like hand-written ones; the end-to-end test only proves they compile.
func TestAddImportPicksTheGroupOfItsKind(t *testing.T) {
	t.Parallel()
	src := "package p\n\nimport (\n\t\"slices\"\n\n\t\"github.com/omoleen/trellis/jobs\"\n)\n"
	cases := []struct{ imp, want string }{
		{"net/http", "import (\n\t\"slices\"\n\t\"net/http\"\n\n\t\"github.com/omoleen/trellis/jobs\"\n)"},
		{"github.com/omoleen/trellis/auth", "\t\"github.com/omoleen/trellis/jobs\"\n\t\"github.com/omoleen/trellis/auth\"\n)"},
		{"m example.com/app/internal/domains/x/module", "\t\"github.com/omoleen/trellis/jobs\"\n\n\tm \"example.com/app/internal/domains/x/module\"\n)"},
		{"slices", "import (\n\t\"slices\"\n\n"},
	}
	for _, c := range cases {
		got, err := addImport(src, c.imp)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(got, c.want) {
			t.Errorf("addImport(%q):\n%s\nwant it to contain:\n%s", c.imp, got, c.want)
		}
	}
	if got, _ := addImport(src, "slices"); strings.Count(got, `"slices"`) != 1 {
		t.Error("an existing import was added twice")
	}
	if _, err := addImport("package p\n", "fmt"); err == nil {
		t.Error("a file without an import block was accepted")
	}
}

func TestGoEditInsertsAtTheMarkerAndRefusesWithoutOne(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), "x.go")
	src := "package p\n\nimport (\n\t\"fmt\"\n)\n\nfunc f() {\n\tfmt.Println()\n\t// trellis:calls\n}\n"
	if err := os.WriteFile(file, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := goEdit(file, map[string]string{"calls": "x := strings.ToUpper(\"a\")\n_ = x"}, "strings"); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(file)
	want := "\tfmt.Println()\n\tx := strings.ToUpper(\"a\")\n\t_ = x\n\t// trellis:calls\n}"
	if !strings.Contains(string(got), want) || !strings.Contains(string(got), "\t\"strings\"\n") {
		t.Fatalf("after goEdit:\n%s", got)
	}
	if err := goEdit(file, map[string]string{"absent": "x"}); err == nil || !strings.Contains(err.Error(), "by hand") {
		t.Fatalf("a missing marker: %v", err)
	}
}

func TestNames(t *testing.T) {
	t.Parallel()
	for _, ok := range []string{"billing", "orders2"} {
		if err := checkName("domain", ok); err != nil {
			t.Errorf("%s: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "Billing", "my-domain", "my_domain", "2fa", "platform", "river", "pgstuff", "type", "app"} {
		if err := checkName("domain", bad); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
	if got := pascal("line_items"); got != "LineItems" {
		t.Errorf("pascal = %s", got)
	}
}

func TestNextMigrationAndAppSchemas(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	dir := filepath.Join(root, "migrations")
	for _, f := range []string{"00001_schema_roles_and_extensions.sql", "00004_schema_create_x.sql", "00007_data_fill.go", "migrations.go"} {
		if err := writeFile(filepath.Join(dir, f), nil); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := nextMigration(root); err != nil || n != "00008" {
		t.Fatalf("nextMigration = %s, %v", n, err)
	}
	if s, err := appSchemas(root); err != nil || len(s) != 1 || s[0] != "migrations/00004_schema_create_x.sql" {
		t.Fatalf("appSchemas = %v, %v (the platform's core files are not the app's)", s, err)
	}
}

// A test binary is a development build: with no checkout to point at, an
// app cannot name a platform version it could fetch.
func TestADevelopmentBuildNeedsACheckout(t *testing.T) {
	t.Parallel()
	if v := platformVersion(); v != "" {
		t.Fatalf("a test binary reported platform version %q", v)
	}
	_, err := NewApp(t.Context(), AppOptions{Dir: filepath.Join(t.TempDir(), "demo"), Module: "example.com/x"}, nil)
	if err == nil || !strings.Contains(err.Error(), "-trellis") {
		t.Fatalf("got %v, want a request for -trellis", err)
	}
}
