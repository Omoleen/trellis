package testkit

import (
	"testing"
	"time"
)

// Eventually polls cond until it reports true, fails on its first error, and
// fails the test when timeout passes. It is the only place tests wait on
// asynchronous work; time.Sleep in a test is a review failure.
func Eventually(t testing.TB, timeout time.Duration, cond func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	wait := 10 * time.Millisecond
	for {
		ok, err := cond()
		if err != nil {
			t.Fatalf("eventually: %v", err)
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("eventually: condition not met within %s", timeout)
		}
		time.Sleep(wait)
		wait = min(wait*2, 500*time.Millisecond)
	}
}
