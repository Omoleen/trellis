package instances_test

import (
	"testing"

	"github.com/omoleen/trellis/instances"
)

func TestDefaultMaxConns(t *testing.T) {
	t.Parallel()
	cases := []struct {
		budget, replicas int
		role             string
		want             int32
	}{
		{400, 10, "api", 24},    // 400 × 0.6 ÷ 10
		{400, 10, "worker", 16}, // 400 × 0.4 ÷ 10
		{10, 20, "api", 2},      // never below 2
		{0, 10, "api", 20},      // no budget: the plain default
		{400, 0, "api", 20},
	}
	for _, c := range cases {
		if got := instances.DefaultMaxConns(c.budget, c.role, c.replicas); got != c.want {
			t.Errorf("DefaultMaxConns(%d, %s, %d) = %d, want %d", c.budget, c.role, c.replicas, got, c.want)
		}
	}
}
