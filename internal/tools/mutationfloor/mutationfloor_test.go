package mutationfloor_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/omoleen/trellis/internal/tools/mutationfloor"
)

const status = `{"targets": [
	{"path": "database/tx.go", "caught": 90, "uncaught": 10, "timeout": 3, "skipped": 20},
	{"path": "database/pool.go", "caught": 10, "uncaught": 0},
	{"path": "apperr/apperr.go", "caught": 30, "uncaught": 10},
	{"path": "fresh/new.go", "caught": 4, "uncaught": 1}
]}`

func rates(t *testing.T) []mutationfloor.Rate {
	t.Helper()
	r, err := mutationfloor.Rates(strings.NewReader(status))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestRatesArePerPackageAndIgnoreTimeouts(t *testing.T) {
	t.Parallel()
	got := map[string]mutationfloor.Rate{}
	for _, r := range rates(t) {
		got[r.Package] = r
	}
	if db := got["database"]; db.Caught != 100 || db.Tested != 110 {
		t.Fatalf("database: %+v, want 100 of 110 (two files, timeouts and skips excluded)", db)
	}
	if got["apperr"].Value != 0.75 {
		t.Fatalf("apperr: %+v", got["apperr"])
	}
}

func TestADropBelowTheFloorFails(t *testing.T) {
	t.Parallel()
	findings, next := mutationfloor.Check(rates(t), map[string]float64{"apperr": 0.80, "database": 0.90}, 0.005, true)
	if len(findings) != 1 || !strings.HasPrefix(findings[0], "apperr: kill rate 0.750 is below its floor 0.800") {
		t.Fatalf("findings = %v", findings)
	}
	if next["apperr"] != 0.80 {
		t.Fatal("a failing package's floor changed")
	}
	if next["database"] != 0.909 || next["fresh"] != 0.8 {
		t.Fatalf("floors after update = %v: database must rise to 0.909, fresh get 0.800", next)
	}
}

func TestFloorsNeverFallAndToleranceAbsorbsNoise(t *testing.T) {
	t.Parallel()
	findings, next := mutationfloor.Check(rates(t), map[string]float64{"database": 0.912}, 0.005, true)
	if len(findings) != 0 {
		t.Fatalf("0.909 against 0.912 is within tolerance: %v", findings)
	}
	if next["database"] != 0.912 {
		t.Fatalf("the floor fell to %v", next["database"])
	}
	_, unchanged := mutationfloor.Check(rates(t), map[string]float64{"database": 0.5}, 0, false)
	if unchanged["database"] != 0.5 || len(unchanged) != 1 {
		t.Fatalf("without update nothing changes: %v", unchanged)
	}
}

func TestFloorsFileRoundTrip(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), ".mutation-floor")
	if f, err := mutationfloor.ReadFloors(file); err != nil || len(f) != 0 {
		t.Fatalf("a missing file is no floors: %v %v", f, err)
	}
	if err := mutationfloor.WriteFloors(file, map[string]float64{"database": 0.912, "apperr": 0.8}); err != nil {
		t.Fatal(err)
	}
	f, err := mutationfloor.ReadFloors(file)
	if err != nil || f["database"] != 0.912 || f["apperr"] != 0.8 {
		t.Fatalf("read back %v %v", f, err)
	}
	if err := os.WriteFile(file, []byte("database lots\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := mutationfloor.ReadFloors(file); err == nil {
		t.Fatal("a malformed floor was accepted")
	}
}
