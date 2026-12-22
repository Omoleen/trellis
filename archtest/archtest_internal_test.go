package archtest

import "testing"

// White-box (T15): an app whose module path sits under the platform's (the
// example app in this repository) is classified as an app, not as trellis.
func TestAnAppUnderThePlatformsPathIsAnApp(t *testing.T) {
	t.Parallel()
	const mod = "github.com/omoleen/trellis/examples/shop"
	if got := classify(mod, mod+"/internal/domains/billing/features/invoices"); got.kind != feature || got.domain != "billing" {
		t.Fatalf("classified as %+v, want the billing invoices feature", got)
	}
	if got := classify(mod, "github.com/omoleen/trellis/database"); got.kind != trellis {
		t.Fatalf("the platform itself: %+v", got)
	}
	if got := classify(mod, "github.com/omoleen/trellis/testkit"); got.kind != trellisTest {
		t.Fatalf("the platform's test helpers: %+v", got)
	}
}
