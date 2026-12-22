package migrate

import (
	"slices"
	"testing"
	"testing/fstest"
)

func TestRequiresReadsOnlyTheHeader(t *testing.T) {
	t.Parallel()
	fsys := fstest.MapFS{"00007_schema_x.sql": {Data: []byte(`
-- +require-backfill 00006_data_a
-- a note about why
-- +require-backfill   00005_data_b
-- +goose Up
ALTER TABLE t ALTER COLUMN c SET NOT NULL;
-- +require-backfill 00001_data_ignored_after_the_first_statement
`)}}
	got, err := requires(fsys, "00007_schema_x.sql")
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"00006_data_a", "00005_data_b"}; !slices.Equal(got, want) {
		t.Fatalf("requires = %v, want %v", got, want)
	}
}

func TestRequiresNoneAndMissingFile(t *testing.T) {
	t.Parallel()
	fsys := fstest.MapFS{"00001_schema_y.sql": {Data: []byte("-- +goose Up\nCREATE TABLE t (c int);\n")}}
	if got, err := requires(fsys, "00001_schema_y.sql"); err != nil || len(got) != 0 {
		t.Fatalf("requires = %v, %v; want none", got, err)
	}
	if _, err := requires(fsys, "missing.sql"); err == nil {
		t.Fatal("missing file: no error")
	}
}
