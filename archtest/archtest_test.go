package archtest_test

import (
	"strings"
	"testing"

	"github.com/omoleen/trellis/archtest"
)

func TestALayoutThatFollowsTheRulesPasses(t *testing.T) {
	t.Parallel()
	vs, err := archtest.Violations("testdata/good")
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range vs {
		t.Errorf("unexpected: %s", v)
	}
}

func TestEveryRuleIsCaught(t *testing.T) {
	t.Parallel()
	vs, err := archtest.Violations("testdata/bad")
	if err != nil {
		t.Fatal(err)
	}
	const b, o = "example.com/shop/internal/domains/billing", "example.com/shop/internal/domains/orders"
	want := map[string]string{ // importer -> imported, "" for layout
		b:                               b + "/features/money",
		b + "/features/invoices#1":      o + "/features/orders",
		b + "/features/invoices#2":      b + "/transport/httpapi",
		b + "/features/invoices#3":      b + "/features/overview/db",
		b + "/features/invoices/db":     b + "/features/money",
		b + "/transport":                b + "/clients",
		b + "/transport/httpapi":        o + "/features/orders",
		b + "/transport/rpcapi":         b + "/features/invoices/db",
		b + "/clients":                  o + "/transport",
		b + "/module":                   o + "/features/orders",
		"example.com/shop/migrations":   "example.com/shop/internal/app",
		"example.com/shop/internal/app": o + "/features/orders/orderstest",
		"internal/tests":                "",
	}
	found := map[string]bool{}
	for _, v := range vs {
		found[v.Package+" -> "+v.Imports] = true
	}
	for from, to := range want {
		from = strings.Split(from, "#")[0]
		if !found[from+" -> "+to] {
			t.Errorf("missed: %s -> %q", from, to)
		}
	}
	if len(vs) != len(want) {
		for _, v := range vs {
			t.Log(v)
		}
		t.Fatalf("%d violations, want %d", len(vs), len(want))
	}
}
