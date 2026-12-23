package tenancy_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/omoleen/trellis/internal/tools/tenancy"
)

func TestReadTheRecordedChoice(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, file string // file "": no trellis.yaml
		want       tenancy.Mode
		fails      bool
	}{
		{name: "no file: an app from before the choice", want: tenancy.RLS},
		{name: "rls", file: "tenancy: rls\n", want: tenancy.RLS},
		{name: "none", file: "# a comment\ntenancy: none\n", want: tenancy.None},
		{name: "no tenancy key", file: "other: x\n", want: tenancy.RLS},
		{name: "unknown value", file: "tenancy: schemas\n", fails: true},
		{name: "not YAML", file: "tenancy: [\n", fails: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			if c.file != "" {
				if err := os.WriteFile(filepath.Join(root, tenancy.File), []byte(c.file), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			got, err := tenancy.Read(root)
			if c.fails {
				if err == nil {
					t.Fatalf("Read = %q, want an error", got)
				}
				return
			}
			if err != nil || got != c.want {
				t.Fatalf("Read = %q, %v; want %q", got, err, c.want)
			}
		})
	}
}

func TestParseTheFlag(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]tenancy.Mode{"": tenancy.RLS, "rls": tenancy.RLS, "none": tenancy.None} {
		if got, err := tenancy.Parse(in); err != nil || got != want {
			t.Errorf("Parse(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, in := range []string{"RLS", "schema", " none"} {
		if _, err := tenancy.Parse(in); err == nil {
			t.Errorf("Parse(%q) accepted", in)
		}
	}
}
