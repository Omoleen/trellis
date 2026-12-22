package querycheck_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/omoleen/trellis/internal/tools/querycheck"
)

func TestAnAppThatFollowsTheRulesPasses(t *testing.T) {
	t.Parallel()
	r, err := querycheck.Check("testdata/good", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range r.Findings {
		t.Errorf("unexpected: %s", f)
	}
	if len(r.Sagas) != 1 || !strings.Contains(r.Sagas[0], "charging the card") {
		t.Fatalf("saga candidates = %v, want the one marker", r.Sagas)
	}
}

func TestEveryRuleIsCaught(t *testing.T) {
	t.Parallel()
	r, err := querycheck.Check("testdata/bad", []string{"orders"})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, f := range r.Findings {
		got = append(got, f.Rule+" "+f.Message)
	}
	want := []string{
		"L8 billing.shared is owned by both invoices and plans", // two owners
		"L8 invoices lists billing.ghosts, which no migration creates",
		"L8 plans lists orders.orders, which is not in schema billing",
		"L8 billing.orphans is created by a migration but owned by no feature",
		"L8 feature retired has no directory",
		"L8 feature unlisted is missing",
		"L5 TouchPlans writes billing.plans", // another feature's table
		"L5 Fix writes billing.invoices",     // a read feature writes
		"D12 ReadOrders reads orders.orders from another domain without a -- cross-domain",
		"D12 ReadSecrets reads orders.secrets, but no migration grants SELECT on it to billing_rw",
		"D12 Peek reads billing.invoices, but orders is a strict domain",
		"L7 PlansWithInvoices in write feature plans reads billing.invoices",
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
