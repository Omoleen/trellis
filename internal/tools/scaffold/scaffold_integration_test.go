//go:build integration

package scaffold_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/omoleen/trellis/internal/tools/migrationcheck"
	"github.com/omoleen/trellis/internal/tools/querycheck"
	"github.com/omoleen/trellis/internal/tools/scaffold"
	"github.com/omoleen/trellis/internal/tools/tenancy"
)

// The generator's contract: an app, two domains and features come out
// compiling, vetted, passing their own tests (archtest included) and every
// platform check, with no hand edits, for either tenancy. Slow: it runs the
// go tool.
func TestAGeneratedAppPassesEveryCheck(t *testing.T) {
	for _, mode := range []tenancy.Mode{tenancy.RLS, tenancy.None} {
		t.Run(string(mode), func(t *testing.T) {
			t.Parallel()
			generatedAppPassesEveryCheck(t, mode)
		})
	}
}

func generatedAppPassesEveryCheck(t *testing.T, mode tenancy.Mode) {
	ctx := context.Background()
	platform, err := filepath.Abs("../../..")
	if err != nil {
		t.Fatal(err)
	}
	// The app's name keys its test template database (<name>-v1), which a
	// shared Postgres server keeps between runs: each tenancy has its own.
	name := map[tenancy.Mode]string{tenancy.RLS: "notes", tenancy.None: "memos"}[mode]
	root := filepath.Join(t.TempDir(), name)
	if _, err := scaffold.NewApp(ctx, scaffold.AppOptions{Dir: root, Module: "example.com/acme/" + name, TrellisPath: platform, Tenancy: string(mode)}, scaffold.Exec); err != nil {
		t.Fatal(err)
	}
	if got, err := tenancy.Read(root); err != nil || got != mode {
		t.Fatalf("trellis.yaml records %q (%v), want %q", got, err, mode)
	}
	for _, d := range []string{"notebooks", "sharing"} {
		if _, err := scaffold.NewDomain(root, d); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range [][2]string{{"notebooks", "notes"}, {"notebooks", "tags"}, {"sharing", "links"}} {
		if _, err := scaffold.NewFeature(ctx, root, f[0], f[1], "", scaffold.Exec); err != nil {
			t.Fatal(err)
		}
	}
	for _, args := range [][]string{
		{"build", "./..."},
		{"vet", "./..."},
		{"vet", "-tags=integration", "./..."},
		{"test", "-count=1", "./..."},
		{"test", "-count=1", "-tags=integration", "./..."}, // its own Postgres tests: the app starts, each feature isolates tenants (rls) or checks permissions (none)
		{"tool", "sqlc", "diff"},
	} {
		if err := scaffold.Exec(ctx, root, "go", args...); err != nil {
			t.Fatal(err)
		}
	}
	if f, err := migrationcheck.Check(filepath.Join(root, "migrations"), mode); err != nil || len(f) != 0 {
		t.Fatalf("check-migrations: %v %v", f, err)
	}
	if r, err := querycheck.Check(root, nil); err != nil || len(r.Findings) != 0 {
		t.Fatalf("check-queries: %v %v", r.Findings, err)
	}

	// What the generator refuses.
	if _, err := scaffold.NewDomain(root, "notebooks"); err == nil {
		t.Error("a second notebooks domain was created")
	}
	if _, err := scaffold.NewFeature(ctx, root, "sharing", "notes", "", scaffold.Exec); err == nil || !strings.Contains(err.Error(), "collide") {
		t.Errorf("a feature name used by another domain: %v", err)
	}
	if _, err := scaffold.NewFeature(ctx, root, "nosuch", "things", "", scaffold.Exec); err == nil {
		t.Error("a feature in a missing domain was created")
	}
	if _, err := scaffold.NewApp(ctx, scaffold.AppOptions{Dir: root, Module: "x.com/y"}, scaffold.Exec); err == nil {
		t.Error("an app was written into a non-empty directory")
	}
	raw, _ := os.ReadFile(filepath.Join(root, "go.mod"))
	if !strings.Contains(string(raw), "replace github.com/omoleen/trellis => \""+platform+"\"") {
		t.Errorf("go.mod does not replace the platform with the checkout:\n%s", raw)
	}
}
