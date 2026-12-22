package timeutil_test

import (
	"testing"
	"time"

	"github.com/omoleen/trellis/timeutil"
)

func TestManualClock(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)
	c := timeutil.NewManual(start)
	if !c.Now().Equal(start) {
		t.Fatalf("Now = %s", c.Now())
	}
	c.Advance(90 * time.Minute)
	if want := start.Add(90 * time.Minute); !c.Now().Equal(want) {
		t.Fatalf("after Advance: %s, want %s", c.Now(), want)
	}
}

func TestSystemClockIsTheWallClock(t *testing.T) {
	t.Parallel()
	before := time.Now()
	got := timeutil.System{}.Now()
	if got.Before(before) || got.After(time.Now()) {
		t.Fatalf("System.Now = %s, outside the call", got)
	}
}
