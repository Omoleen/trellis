package testkit_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/omoleen/trellis/testkit"
)

// fakeT records a fatal failure and stops the caller, as testing.T does.
type fakeT struct {
	testing.TB
	failed string
}

type stopped struct{}

func (f *fakeT) Helper() {}
func (f *fakeT) Fatalf(format string, args ...any) {
	f.failed = fmt.Sprintf(format, args...)
	panic(stopped{})
}

func run(f *fakeT, fn func()) {
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(stopped); !ok {
				panic(r)
			}
		}
	}()
	fn()
}

func TestEventuallyReturnsOnceTheConditionHolds(t *testing.T) {
	t.Parallel()
	calls := 0
	testkit.Eventually(t, time.Second, func() (bool, error) {
		calls++
		return calls == 3, nil
	})
	if calls != 3 {
		t.Fatalf("polled %d times, want 3 (stop as soon as it holds)", calls)
	}
}

func TestEventuallyFailsOnTheFirstError(t *testing.T) {
	t.Parallel()
	f := &fakeT{TB: t}
	calls := 0
	run(f, func() {
		testkit.Eventually(f, time.Second, func() (bool, error) {
			calls++
			return false, errors.New("query failed")
		})
	})
	if calls != 1 || f.failed != "eventually: query failed" {
		t.Fatalf("calls=%d failed=%q, want one call and the error reported", calls, f.failed)
	}
}

func TestEventuallyFailsAfterTheTimeout(t *testing.T) {
	t.Parallel()
	f := &fakeT{TB: t}
	start := time.Now()
	run(f, func() {
		testkit.Eventually(f, 100*time.Millisecond, func() (bool, error) { return false, nil })
	})
	elapsed := time.Since(start)
	if f.failed != "eventually: condition not met within 100ms" {
		t.Fatalf("failed=%q", f.failed)
	}
	if elapsed < 100*time.Millisecond || elapsed > time.Second {
		t.Fatalf("gave up after %s, want just past 100ms", elapsed)
	}
}
