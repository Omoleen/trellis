package addmigrations_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/omoleen/trellis/internal/tools/addmigrations"
)

var core = fstest.MapFS{
	"00001_schema_roles.sql": {Data: []byte("-- roles\n")},
	"00002_schema_queue.sql": {Data: []byte("-- queue\n")},
}

func TestCopyWritesMissingFilesAndSkipsIdenticalOnes(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "00001_schema_roles.sql"), []byte("-- roles\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	written, err := addmigrations.Copy(core, dir)
	if err != nil || !slices.Equal(written, []string{"00002_schema_queue.sql"}) {
		t.Fatalf("written %v, %v", written, err)
	}
	if again, err := addmigrations.Copy(core, dir); err != nil || len(again) != 0 {
		t.Fatalf("a second run wrote %v, %v", again, err)
	}
}

func TestCopyRefusesToChangeAnAppliedMigration(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "00001_schema_roles.sql"), []byte("-- edited\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := addmigrations.Copy(core, dir)
	if err == nil || !strings.Contains(err.Error(), "never change") {
		t.Fatalf("got %v", err)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "00001_schema_roles.sql")); string(b) != "-- edited\n" {
		t.Fatal("the app's file was overwritten")
	}
}
