package gatecheck_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/omoleen/trellis/internal/tools/gatecheck"
)

const root = "testdata/repo"

func check(t *testing.T, designs string, opts gatecheck.Options) []string {
	t.Helper()
	opts.Root = root
	fs, err := gatecheck.Check(filepath.Join(root, designs), opts)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, f := range fs {
		out = append(out, f.Rule+" "+f.Message)
	}
	return out
}

func TestAPassedLightGateWithRealEvidencePasses(t *testing.T) {
	t.Parallel()
	if got := check(t, "docs/design/good", gatecheck.Options{}); len(got) != 0 {
		t.Fatalf("unexpected findings:\n%s", strings.Join(got, "\n"))
	}
}

func TestEveryEvidenceRuleIsCaught(t *testing.T) {
	t.Parallel()
	got := check(t, "docs/design/bad", gatecheck.Options{})
	want := []string{
		"GE1 PASS cites no repository path that exists",
		"GE2 N/A needs a reason",
		"GD1 result \"MAYBE\" is not PASS, FAIL or N/A",
		"GP9 missing from the gate",
		"result PASSED with 1 failing checks",
		"GD11 TestSendReminder_Once does not exist in the repository",
		"GD11 traceability row names no test",
	}
	for _, w := range want {
		if !slices.ContainsFunc(got, func(g string) bool { return strings.HasPrefix(g, w) }) {
			t.Errorf("missed: %s", w)
		}
	}
	if len(got) != len(want) {
		t.Fatalf("%d findings, want %d:\n%s", len(got), len(want), strings.Join(got, "\n"))
	}
}

func TestTraceabilityTestsMustHavePassed(t *testing.T) {
	t.Parallel()
	results := filepath.Join(t.TempDir(), "results.json")
	json := `{"Action":"run","Test":"TestCreateInvoice_OtherTenantCannotRead"}
{"Action":"pass","Test":"TestCreateInvoice_OtherTenantCannotRead"}
{"Action":"run","Test":"TestCreateInvoice_Idempotent"}
{"Action":"pass","Test":"TestCreateInvoice_Idempotent/retry"}
{"Action":"fail","Test":"TestCreateInvoice_Idempotent"}
`
	if err := os.WriteFile(results, []byte(json), 0o644); err != nil {
		t.Fatal(err)
	}
	got := check(t, "docs/design/good", gatecheck.Options{TestResults: results})
	if len(got) != 1 || !strings.Contains(got[0], "TestCreateInvoice_Idempotent did not pass") {
		t.Fatalf("got %v, want only the failed test reported", got)
	}
}

func TestAPRThatNeedsADesignMustIncludeAPassedOne(t *testing.T) {
	t.Parallel()
	migration := []string{"migrations/00009_schema_add_reminders.sql", "README.md"}
	if got := check(t, "docs/design/good", gatecheck.Options{Changed: migration}); len(got) != 1 || !strings.Contains(got[0], "without a PASSED design") {
		t.Fatalf("a migration with no design: %v", got)
	}
	withDesign := append(slices.Clone(migration), "docs/design/good/001-create-invoice/design.md")
	if got := check(t, "docs/design/good", gatecheck.Options{Changed: withDesign}); len(got) != 0 {
		t.Fatalf("a migration with its passed design: %v", got)
	}
	if got := check(t, "docs/design/good", gatecheck.Options{Changed: migration, NoDesign: "typo fix in a comment"}); len(got) != 0 {
		t.Fatalf("with a stated reason: %v", got)
	}
	tests := []string{"internal/domains/billing/features/invoices/service_integration_test.go", "internal/domains/billing/transport/httpapi/register.go"}
	if got := check(t, "docs/design/good", gatecheck.Options{Changed: tests}); len(got) != 1 {
		t.Fatalf("a register.go change needs a design: %v", got)
	}
}
