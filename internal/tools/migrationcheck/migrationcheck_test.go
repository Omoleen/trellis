package migrationcheck_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/omoleen/trellis/internal/tools/migrationcheck"
)

func TestAFolderThatFollowsTheRulesPasses(t *testing.T) {
	t.Parallel()
	got, err := migrationcheck.Check("testdata/good")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range got {
		t.Errorf("unexpected: %s", f)
	}
}

func TestThePlatformsOwnMigrationsPass(t *testing.T) {
	t.Parallel()
	got, err := migrationcheck.Check("../../../migrations")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range got {
		t.Errorf("core migration: %s", f)
	}
}

func TestEveryRuleIsCaught(t *testing.T) {
	t.Parallel()
	got, err := migrationcheck.Check("testdata/bad")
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
