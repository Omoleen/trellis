package main

import (
	"bytes"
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
		{[]string{"add-migrations", t.TempDir()}, 0, "added 00001_schema_roles_and_extensions.sql"},
		{[]string{"check-queries", "../../internal/tools/querycheck/testdata/good"}, 0, "saga candidate:"},
		{[]string{"check-queries", "-strict", "orders", "../../internal/tools/querycheck/testdata/bad"}, 1, "orders is a strict domain"},
		{[]string{"check-queries", "-nope", "x"}, 2, "usage"},
	}
	for _, c := range cases {
		var out, errOut bytes.Buffer
		if code := run(c.args, &out, &errOut); code != c.code || !strings.Contains(out.String()+errOut.String(), c.out) {
			t.Errorf("trellis %v: exit %d, output %q; want exit %d containing %q", c.args, code, out.String()+errOut.String(), c.code, c.out)
		}
	}
}
