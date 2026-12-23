package migrationcheck_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/omoleen/trellis/internal/tools/migrationcheck"
	"github.com/omoleen/trellis/internal/tools/tenancy"
)

func TestAFolderThatFollowsTheRulesPasses(t *testing.T) {
	t.Parallel()
	got, err := migrationcheck.Check("testdata/good", tenancy.RLS)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range got {
		t.Errorf("unexpected: %s", f)
	}
}

func TestThePlatformsOwnMigrationsPass(t *testing.T) {
	t.Parallel()
	got, err := migrationcheck.Check("../../../migrations", tenancy.RLS)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range got {
		t.Errorf("core migration: %s", f)
	}
}

func TestEveryRuleIsCaught(t *testing.T) {
	t.Parallel()
	got, err := migrationcheck.Check("testdata/bad", tenancy.RLS)
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, f := range got {
		lines = append(lines, f.String())
	}
	want := []string{
		"00001_schema_orders.sql: M1: number 00001 is also used by 00001_schema_again.sql", // reported on the later file
		"00001_schema_orders.sql: M2:",                                           // DML in a schema file
		"00001_schema_orders.sql: D4: orders.orders has no tenant_id",            // no tenant column
		"00001_schema_orders.sql: D4: orders.lines must ENABLE and FORCE",        // RLS not forced
		"00001_schema_orders.sql: D5: foreign key orders.lines -> orders.orders", // single-column FK
		"00001_schema_orders.sql: D10: schema orders needs its role orders_rw",   // no guarded role
		"00002_schema_late.sql: M5: requires backfill 00009_data_not_yet",        // unknown backfill
		"00002_schema_late.sql: M8: ALTER TABLE orders.lines on an existing table needs SET lock_timeout",
		"00002_schema_late.sql: M8: an index on existing table orders.lines must be CREATE INDEX CONCURRENTLY",
		"00002_schema_late.sql: M8: CREATE INDEX on existing table orders.lines needs SET lock_timeout",
		"3_schema_badname.sql: M1/M2/M3: name must be",
	}
	for _, w := range want {
		if !slices.ContainsFunc(lines, func(l string) bool { return strings.HasPrefix(l, w) }) {
			t.Errorf("missed: %s", w)
		}
	}
	// The second ALTER follows a 30s lock_timeout: still too long.
	if n := countPrefix(lines, "00002_schema_late.sql: M8: ALTER TABLE"); n != 2 {
		t.Errorf("%d ALTER TABLE lock_timeout findings, want 2 (none set, then 30s)", n)
	}
	if len(lines) != len(want)+1 {
		t.Fatalf("%d findings, want %d:\n%s", len(lines), len(want)+1, strings.Join(lines, "\n"))
	}
}

func countPrefix(lines []string, p string) int {
	n := 0
	for _, l := range lines {
		if strings.HasPrefix(l, p) {
			n++
		}
	}
	return n
}

// An app without tenants has no tenant_id: D4 and D5 do not apply there,
// and the same tables fail both in an RLS app.
func TestTheTenantRulesApplyToRLSAppsOnly(t *testing.T) {
	t.Parallel()
	got, err := migrationcheck.Check("testdata/none/migrations", tenancy.None)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range got {
		t.Errorf("unexpected in a none app: %s", f)
	}
	got, err = migrationcheck.Check("testdata/none/migrations", tenancy.RLS)
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, f := range got {
		lines = append(lines, f.String())
	}
	for _, w := range []string{
		"00001_schema_notes.sql: D4: notes.notebooks has no tenant_id",
		"00001_schema_notes.sql: D4: notes.notes has no tenant_id",
		"00001_schema_notes.sql: D5: foreign key notes.notes -> notes.notebooks",
	} {
		if !slices.ContainsFunc(lines, func(l string) bool { return strings.HasPrefix(l, w) }) {
			t.Errorf("an RLS app missed: %s", w)
		}
	}
	// The other rules still hold without tenants.
	got, err = migrationcheck.Check("testdata/bad", tenancy.None)
	if err != nil {
		t.Fatal(err)
	}
	var rules []string
	for _, f := range got {
		rules = append(rules, f.Rule)
	}
	if slices.Contains(rules, "D4") || slices.Contains(rules, "D5") || !slices.Contains(rules, "D10") || !slices.Contains(rules, "M8") {
		t.Errorf("a none app's findings: %v", rules)
	}
}
