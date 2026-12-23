package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// White-box (T15): run is main without os.Exit.

func TestCommands(t *testing.T) {
	t.Parallel()
	cases := []struct {
		args []string
		code int
		out  string
	}{
		{[]string{}, 2, "usage"},
		{[]string{"frobnicate", "x"}, 2, "usage"},
		{[]string{"check-migrations", "../../migrations"}, 0, ""},
		{[]string{"check-migrations", "../../internal/tools/migrationcheck/testdata/bad"}, 1, "D4"},
		{[]string{"check-migrations", "/does/not/exist"}, 2, "no such file"},
		{[]string{"check-migrations", "../../internal/tools/migrationcheck/testdata/none/migrations"}, 0, ""}, // tenancy: none beside it
		{[]string{"new", "app", "-module", "x.com/y", "-tenancy", "schemas", filepath.Join(t.TempDir(), "notes")}, 1, `tenancy "schemas": rls or none`},
		{[]string{"add-migrations", t.TempDir()}, 0, "added 00001_schema_roles_and_extensions.sql"},
		{[]string{"check-queries", "../../internal/tools/querycheck/testdata/good"}, 0, "saga candidate:"},
		{[]string{"check-queries", "-strict", "orders", "../../internal/tools/querycheck/testdata/bad"}, 1, "orders is a strict domain"},
		{[]string{"check-queries", "-nope", "x"}, 2, "usage"},
		{[]string{"check-gate", "-root", "../../internal/tools/gatecheck/testdata/repo", "../../internal/tools/gatecheck/testdata/repo/docs/design/good"}, 0, ""},
		{[]string{"check-gate", "-root", "../../internal/tools/gatecheck/testdata/repo", "../../internal/tools/gatecheck/testdata/repo/docs/design/bad"}, 1, "GP9"},
		{[]string{"check-mutation-floor", "-status", "/does/not/exist.json", "floors"}, 2, "no such file"},
	}
	for _, c := range cases {
		var out, errOut bytes.Buffer
		if code := run(c.args, &out, &errOut); code != c.code || !strings.Contains(out.String()+errOut.String(), c.out) {
			t.Errorf("trellis %v: exit %d, output %q; want exit %d containing %q", c.args, code, out.String()+errOut.String(), c.code, c.out)
		}
	}
}

func TestMutationFloorCommand(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	status := filepath.Join(dir, "status.json")
	floor := filepath.Join(dir, ".mutation-floor")
	if err := os.WriteFile(status, []byte(`{"targets":[{"path":"database/tx.go","caught":9,"uncaught":1}]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	if code := run([]string{"check-mutation-floor", "-status", status, "-update", floor}, &out, &errOut); code != 0 {
		t.Fatalf("first run: %d %s", code, errOut.String())
	}
	if b, _ := os.ReadFile(floor); !strings.Contains(string(b), "database 0.900") {
		t.Fatalf("floor file = %q", b)
	}
	if err := os.WriteFile(status, []byte(`{"targets":[{"path":"database/tx.go","caught":7,"uncaught":3}]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if code := run([]string{"check-mutation-floor", "-status", status, floor}, &out, &errOut); code != 1 || !strings.Contains(out.String(), "below its floor") {
		t.Fatalf("a drop: exit %d, %s", code, out.String())
	}
}
