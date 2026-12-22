package shop_test

import (
	"testing"

	"github.com/omoleen/trellis/archtest"
)

// TestArchitecture enforces the import rules of BASE §2.3 (L3).
func TestArchitecture(t *testing.T) { archtest.Check(t, ".") }
